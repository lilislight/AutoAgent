"""Minimal single-process in-memory Graph Runtime for Core Prototype 01.1."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextvars import copy_context
from dataclasses import dataclass, field, replace
import inspect
import time
from typing import Any, Literal as TypingLiteral
import uuid

from .compiler import CompileError, EdgeIR, LoopIR, NodeIR, WorkflowIR, compile_workflow, parse_operator_contract
from .models import (
    AggregationView,
    ConditionView,
    DELETE,
    MappingView,
    Operator,
    OutputView,
    Ref,
    StreamMeta,
    Workflow,
)
from .resolver import AttemptOutcome, AttemptSummary, ExecutableRef, ExecutableResolver, ResolveInfo
from .resources import ExecutionInfo, activate_attempt_scope, create_attempt_scope, pure_stage_scope
from .state import (
    CommitFailedError,
    CommitKind,
    CommitRecord,
    CommitStore,
    InMemoryCommitStore,
    MappingError,
    OccurrenceState,
    ResolverError,
    RuntimeState,
    TraceEvent,
    UnitState,
    UnknownOutcomeError,
    WorkflowDeadlockError,
    WorkflowError,
    apply_context_updates,
)
from .values import EMPTY_MAP, FrozenMap, freeze, thaw

TraceMode = TypingLiteral["full", "commits_only", "off"]


class _RuntimeDeadlineExceeded(Exception):
    """Internal sentinel separating Runtime timeout enforcement from business TimeoutError."""


@dataclass(frozen=True, slots=True)
class RunResult:
    """Outcome returned by Runtime.run()."""

    invocation_id: str
    status: str
    output: Any
    context: FrozenMap
    state: RuntimeState
    commit_count: int
    steps: int
    traces: tuple[TraceEvent, ...] = ()


@dataclass(slots=True)
class _UnitExecCtx:
    unit_id: str
    unit_index: int
    unit_input: Any  # Deeply frozen canonical value (A01)
    attempt_no: int = 0
    active_token: str = ""  # Empty until P1 ACK; revoked immediately on failure/timeout/cancel (A04)
    settled: bool = False
    history: list[AttemptSummary] = field(default_factory=list)


class FencingGate:
    """Per-unit fencing controller: only active after P1 ACK and revoked immediately on exit/timeout."""

    def __init__(self, unit_ctx: _UnitExecCtx, on_reject: Callable[[str, str], None]) -> None:
        self._ctx = unit_ctx
        self._on_reject = on_reject

    def accept_chunk(self, attempt_token: str) -> bool:
        if not attempt_token or self._ctx.settled or attempt_token != self._ctx.active_token:
            self._on_reject("stale_chunk", attempt_token)
            return False
        return True

    def accept_result(self, attempt_token: str) -> bool:
        if not attempt_token or self._ctx.settled or attempt_token != self._ctx.active_token:
            self._on_reject("stale_result", attempt_token)
            return False
        return True


def _reject_awaitable(val: Any, label: str) -> Any:
    """Guard against a pure hook accidentally returning a coroutine/awaitable."""
    if inspect.isawaitable(val):
        close = getattr(val, "close", None)
        if callable(close):
            close()
        raise MappingError(f"{label} must be synchronous and pure, but returned an awaitable.")
    return val


def _traverse_path(value: Any, path: tuple[str, ...], root_label: str) -> Any:
    cur = value
    for idx, key in enumerate(path):
        if cur is None:
            joined = ".".join(path[: idx + 1])
            raise MappingError(f"Cannot traverse {root_label}.{joined}: intermediate value is None.")
        if isinstance(cur, Mapping):
            if key not in cur:
                joined = ".".join(path[: idx + 1])
                raise MappingError(f"Missing key {root_label}.{joined}.")
            cur = cur[key]
        elif hasattr(cur, key):
            cur = getattr(cur, key)
        else:
            joined = ".".join(path[: idx + 1])
            raise MappingError(f"Missing attribute/key {root_label}.{joined} on {type(cur).__name__}.")
    return cur


def _eval_ref(
    ref: Ref,
    *,
    context: FrozenMap,
    incoming: Mapping[str, Any],
    invocation_input: Any,
    result: Any = None,
) -> Any:
    if ref.root == "literal":
        return ref.value
    if ref.root == "invocation_input":
        return _traverse_path(invocation_input, ref.path, "InvocationInput")
    if ref.root == "context":
        return _traverse_path(context, ref.path, "Context")
    if ref.root == "result":
        return _traverse_path(result, ref.path, "Result")
    if ref.root == "incoming":
        if not ref.path or ref.path == ("all",):
            return incoming
        edge_id = ref.path[0]
        if edge_id not in incoming:
            raise MappingError(f"Incoming edge {edge_id!r} was not selected in this occurrence.")
        return _traverse_path(incoming[edge_id], ref.path[1:], f"Incoming[{edge_id!r}]")
    raise MappingError(f"Unknown Ref root: {ref.root!r}.")


def _eval_template(
    tmpl: Any,
    *,
    context: FrozenMap,
    incoming: Mapping[str, Any],
    invocation_input: Any,
    result: Any = None,
) -> Any:
    if isinstance(tmpl, Ref):
        return _eval_ref(
            tmpl,
            context=context,
            incoming=incoming,
            invocation_input=invocation_input,
            result=result,
        )
    if isinstance(tmpl, dict):
        return {
            k: _eval_template(
                v,
                context=context,
                incoming=incoming,
                invocation_input=invocation_input,
                result=result,
            )
            for k, v in tmpl.items()
        }
    if isinstance(tmpl, list):
        return [
            _eval_template(
                v,
                context=context,
                incoming=incoming,
                invocation_input=invocation_input,
                result=result,
            )
            for v in tmpl
        ]
    if isinstance(tmpl, tuple):
        return tuple(
            _eval_template(
                v,
                context=context,
                incoming=incoming,
                invocation_input=invocation_input,
                result=result,
            )
            for v in tmpl
        )
    return tmpl


class _InvocationRunner:
    """Isolated execution state for a single Invocation."""

    def __init__(
        self,
        *,
        ir: WorkflowIR,
        invocation_id: str,
        invocation_input: Any,
        initial_context: Mapping[str, Any],
        resources: Mapping[str, Any],
        resolver: ExecutableResolver | None,
        store: CommitStore,
        trace_mode: TraceMode,
        on_stream_chunk: Callable[[TraceEvent], None] | None,
        on_fencing_gate: Callable[[str, str, FencingGate], None] | None,
    ) -> None:
        self.ir = ir
        self.invocation_id = invocation_id
        self.invocation_input = freeze(invocation_input)
        self.resources = dict(resources)
        self.resolver = resolver
        self.store = store
        self.trace_mode = trace_mode
        self.on_stream_chunk = on_stream_chunk
        self.on_fencing_gate = on_fencing_gate

        merged_ctx = dict(ir.initial_context)
        merged_ctx.update(initial_context)
        self._initial_ctx = FrozenMap(merged_ctx)
        self.state = RuntimeState(
            invocation_id=invocation_id,
            workflow_id=ir.id,
            workflow_version=ir.version,
            status="running",
            sequence=0,
            context=self._initial_ctx,
            context_versions=EMPTY_MAP,
            active_occurrences=EMPTY_MAP,
        )

        self._commit_lock = asyncio.Lock()
        self.commit_count = 0
        self.steps = 0
        self.traces: list[TraceEvent] = []
        self._occ_seq = 0
        self._token_seq = 0

        # Scheduler state (B01: retained in runner until RuntimeState/SchedulerState is designed)
        self._edge_decisions: dict[str, dict[str, tuple[str, Any]]] = {"": {}}
        self._node_handled: dict[str, set[str]] = {"": set()}
        self._loop_iter: dict[str, int] = {}
        self._active_loop_scopes: dict[str, str] = {}
        self._exit_outputs: list[tuple[str, Any]] = []
        self._ready_queue: deque[tuple[str, str, dict[str, Any]]] = deque()
        self._running_tasks: set[asyncio.Task[None]] = set()
        self._observe_tasks: set[asyncio.Task[None]] = set()
        self._fatal_error: BaseException | None = None
        self._done_event = asyncio.Event()

    def _emit_trace(self, ev: TraceEvent) -> None:
        if self.trace_mode == "off":
            return
        if self.trace_mode == "commits_only" and ev.kind != "commit":
            return
        self.traces.append(ev)

    async def _commit_transition(
        self,
        kind: CommitKind,
        transition: Callable[[RuntimeState], RuntimeState],
        *,
        node_id: str | None = None,
        occurrence_id: str | None = None,
        unit_id: str | None = None,
        attempt_no: int | None = None,
        operator_id: str | None = None,
        operator_version: str | None = None,
    ) -> RuntimeState:
        """Atomically compute candidate state from latest committed state and commit via CommitStore."""
        async with self._commit_lock:
            expected_seq = self.state.sequence
            candidate = transition(self.state)
            next_state = replace(candidate, sequence=expected_seq + 1)
            rec = CommitRecord(
                invocation_id=self.invocation_id,
                sequence=next_state.sequence,
                kind=kind,
                node_id=node_id,
                occurrence_id=occurrence_id,
                unit_id=unit_id,
                attempt_no=attempt_no,
                operator_id=operator_id,
                operator_version=operator_version,
            )
            await self.store.commit(expected_seq, next_state, rec)
            self.state = next_state
            self.commit_count += 1
            if self.trace_mode != "off":
                self._emit_trace(
                    TraceEvent(
                        invocation_id=self.invocation_id,
                        kind="commit",
                        node_id=node_id,
                        occurrence_id=occurrence_id,
                        unit_id=unit_id,
                        attempt_no=attempt_no,
                        operator_id=operator_id,
                        operator_version=operator_version,
                        commit_kind=kind,
                    )
                )
            return next_state

    def _scope_for_edge(self, src_scope: str, edge: EdgeIR) -> str:
        src_loop = self.ir.nodes[edge.source].loop_id
        tgt_loop = self.ir.nodes[edge.target].loop_id
        if src_loop == tgt_loop:
            return src_scope
        if tgt_loop is not None and src_loop is None:
            return ""
        if src_loop is not None and tgt_loop is None:
            return ""
        return src_scope

    def _record_edge_decision(self, scope: str, edge_id: str, status: str, payload: Any) -> None:
        bucket = self._edge_decisions.setdefault(scope, {})
        bucket[edge_id] = (status, payload)

    def _start_loop_iteration(self, loop_ir: LoopIR, incoming_payloads: dict[str, Any]) -> None:
        next_iter = self._loop_iter.get(loop_ir.id, 0) + 1
        if next_iter > self.ir.max_loop_iterations:
            raise WorkflowError(
                f"Loop {loop_ir.id!r} exceeded max_loop_iterations ({self.ir.max_loop_iterations})."
            )
        prev_scope = self._active_loop_scopes.get(loop_ir.id)
        if prev_scope is not None:
            self._edge_decisions.pop(prev_scope, None)
            self._node_handled.pop(prev_scope, None)
        self._loop_iter[loop_ir.id] = next_iter
        new_scope = f"{loop_ir.id}#{next_iter}"
        self._active_loop_scopes[loop_ir.id] = new_scope
        self._edge_decisions[new_scope] = {}
        self._node_handled[new_scope] = {loop_ir.header}
        self._ready_queue.append((new_scope, loop_ir.header, incoming_payloads))

    def _check_node_ready(self, scope: str, node_id: str) -> None:
        nir = self.ir.nodes[node_id]
        if nir.is_loop_header and scope == "":
            handled = self._node_handled.setdefault("", set())
            if node_id in handled:
                return
            loop_ir = self.ir.loops[nir.loop_id]  # type: ignore[index]
            entry_edges = [self.ir.edges[eid] for eid in loop_ir.entry_edges]
            decisions = self._edge_decisions.get("", {})
            if not all(e.id in decisions for e in entry_edges):
                return
            handled.add(node_id)
            selected = {e.id: decisions[e.id][1] for e in entry_edges if decisions[e.id][0] == "selected"}
            for e in entry_edges:
                decisions.pop(e.id, None)
            if selected:
                self._start_loop_iteration(loop_ir, selected)
            else:
                for exit_eid in loop_ir.exit_edges:
                    exit_edge = self.ir.edges[exit_eid]
                    self._record_edge_decision("", exit_eid, "not_selected", None)
                    self._check_node_ready("", exit_edge.target)
            return

        if nir.is_loop_header and nir.loop_id is not None and scope.startswith(f"{nir.loop_id}#"):
            loop_ir = self.ir.loops[nir.loop_id]
            backedges = [self.ir.edges[eid] for eid in loop_ir.backedges]
            decisions = self._edge_decisions.get(scope, {})
            if not all(e.id in decisions for e in backedges):
                return
            selected = {e.id: decisions[e.id][1] for e in backedges if decisions[e.id][0] == "selected"}
            for e in backedges:
                decisions.pop(e.id, None)
            if selected:
                self._start_loop_iteration(loop_ir, selected)
            else:
                self._edge_decisions.pop(scope, None)
                self._node_handled.pop(scope, None)
                self._active_loop_scopes.pop(loop_ir.id, None)
                outer_decisions = self._edge_decisions.setdefault("", {})
                outer_handled = self._node_handled.setdefault("", set())
                for exit_eid in loop_ir.exit_edges:
                    exit_edge = self.ir.edges[exit_eid]
                    if exit_eid not in outer_decisions and exit_edge.target not in outer_handled:
                        self._record_edge_decision("", exit_eid, "not_selected", None)
                        self._check_node_ready("", exit_edge.target)
            return

        handled = self._node_handled.setdefault(scope, set())
        if node_id in handled:
            return
        inc_edges = [e for e in self.ir.incoming[node_id] if not e.is_backedge]
        decisions = self._edge_decisions.get(scope, {})
        if not all(e.id in decisions for e in inc_edges):
            return
        handled.add(node_id)
        selected = {e.id: decisions[e.id][1] for e in inc_edges if decisions[e.id][0] == "selected"}
        for e in inc_edges:
            decisions.pop(e.id, None)
        if selected:
            self._ready_queue.append((scope, node_id, selected))
        else:
            self._propagate_skip(scope, node_id)

    def _propagate_skip(self, scope: str, node_id: str) -> None:
        src_loop = self.ir.nodes[node_id].loop_id
        for edge in self.ir.outgoing[node_id]:
            tgt_loop = self.ir.nodes[edge.target].loop_id
            if src_loop is not None and tgt_loop is None:
                continue
            target_scope = self._scope_for_edge(scope, edge)
            self._record_edge_decision(target_scope, edge.id, "not_selected", None)
            self._check_node_ready(target_scope, edge.target)

    async def _resolve_operator(
        self,
        nir: NodeIR,
        uctx: _UnitExecCtx,
        occurrence_id: str,
    ) -> Operator:
        if isinstance(nir.executable, Operator):
            return nir.executable
        ref: ExecutableRef = nir.executable
        if self.resolver is None:
            raise ResolverError(
                f"Node {nir.id!r} uses ExecutableRef {ref.ref_id!r}, but no ExecutableResolver was provided."
            )
        # ResolveInfo.unit_input is deeply frozen canonical data (A01)
        info = ResolveInfo(
            invocation_id=self.invocation_id,
            node_id=nir.id,
            occurrence_id=occurrence_id,
            unit_id=uctx.unit_id,
            unit_index=uctx.unit_index,
            attempt_no=uctx.attempt_no,
            unit_input=uctx.unit_input,
            previous_attempts=tuple(uctx.history),
        )
        resolve_fn = self.resolver.resolve
        is_async_resolve = inspect.iscoroutinefunction(resolve_fn)
        last_exc: Exception | None = None
        for _ in range(max(1, ref.max_resolve_retries)):
            try:
                if is_async_resolve:
                    resolved = await asyncio.wait_for(resolve_fn(ref, info), timeout=ref.resolver_timeout_seconds)
                else:
                    # Enforce real timeout on blocking synchronous resolvers via thread offload (A03)
                    resolved = await asyncio.wait_for(
                        asyncio.to_thread(resolve_fn, ref, info),
                        timeout=ref.resolver_timeout_seconds,
                    )
                    if inspect.isawaitable(resolved):
                        resolved = await asyncio.wait_for(resolved, timeout=ref.resolver_timeout_seconds)
                op = resolved if isinstance(resolved, Operator) else Operator(resolved)
                try:
                    op_contract = parse_operator_contract(op, nir.stream)
                except CompileError as exc:
                    raise ResolverError(
                        f"Resolved operator {op.resolved_id!r} failed signature/contract validation: {exc}"
                    ) from exc
                if nir.stream is not None and nir.timeout is not None and inspect.isgeneratorfunction(op.handler):
                    raise ResolverError(
                        f"Resolved operator {op.resolved_id!r} is a sync generator, unsupported with TimeoutPolicy."
                    )
                if not op_contract.is_compatible_with(ref.expected_contract):
                    raise ResolverError(
                        f"Resolved operator {op.resolved_id!r} (v{op.version}) violates expected contract for {ref.ref_id!r}."
                    )
                return op
            except ResolverError:
                raise
            except asyncio.TimeoutError:
                last_exc = ResolverError(
                    f"ExecutableResolver timed out after {ref.resolver_timeout_seconds}s for {ref.ref_id!r}."
                )
            except Exception as exc:
                last_exc = ResolverError(f"ExecutableResolver failed for {ref.ref_id!r}: {exc}")
        assert last_exc is not None
        raise last_exc

    def _schedule_resolver_observe(self, nir: NodeIR, outcome: AttemptOutcome) -> None:
        """Non-blocking, bounded side-channel feedback strictly AFTER P2/P5 commit (A03)."""
        if self.resolver is None or not isinstance(nir.executable, ExecutableRef):
            return
        timeout_sec = nir.executable.resolver_timeout_seconds
        observe_fn = self.resolver.observe

        async def _run_observe() -> None:
            try:
                if inspect.iscoroutinefunction(observe_fn):
                    await asyncio.wait_for(observe_fn(outcome), timeout=timeout_sec)
                else:
                    res = await asyncio.wait_for(asyncio.to_thread(observe_fn, outcome), timeout=timeout_sec)
                    if inspect.isawaitable(res):
                        await asyncio.wait_for(res, timeout=timeout_sec)
            except Exception:
                pass

        task = asyncio.create_task(_run_observe())
        self._observe_tasks.add(task)
        task.add_done_callback(self._observe_tasks.discard)

    async def _run_single_attempt(
        self,
        nir: NodeIR,
        op: Operator,
        uctx: _UnitExecCtx,
        occurrence_id: str,
        attempt_token: str,
        gate: FencingGate,
        emitted_box: list[bool],
    ) -> Any:
        exec_info = ExecutionInfo(
            invocation_id=self.invocation_id,
            node_id=nir.id,
            occurrence_id=occurrence_id,
            unit_id=uctx.unit_id,
            unit_index=uctx.unit_index,
            attempt_no=uctx.attempt_no,
            attempt_token=attempt_token,
            operator_id=op.resolved_id,
            operator_version=op.version,
        )
        timeout_sec = nir.timeout.seconds if nir.timeout is not None else None
        has_input = nir.unit_input_contract is not None
        # Materialize a fresh isolated business input per attempt from frozen canonical input (A01)
        call_arg = nir.unit_input_contract.validate(uctx.unit_input) if has_input else None

        if nir.stream is not None:
            return await self._run_stream_attempt(
                nir, op, exec_info, has_input, call_arg, timeout_sec, gate, emitted_box
            )

        handler = op.handler
        scope = create_attempt_scope(self.resources, exec_info)

        if inspect.iscoroutinefunction(handler):
            async def _coro_entry() -> Any:
                with activate_attempt_scope(scope):
                    return await (handler(call_arg) if has_input else handler())

            task = asyncio.create_task(_coro_entry())
            try:
                if timeout_sec is not None:
                    done, _ = await asyncio.wait({task}, timeout=timeout_sec)
                    if task not in done:
                        # Immediately revoke gate and attempt scope before cancelling (A04, A05)
                        uctx.active_token = ""
                        scope.revoke()
                        task.cancel()
                        # Give misbehaving coroutines a brief grace window to unwind without blocking forever
                        await asyncio.wait({task}, timeout=0.05)
                        raise _RuntimeDeadlineExceeded()
                    return task.result()
                return await task
            finally:
                scope.revoke()
                if not task.done():
                    task.cancel()

        # Synchronous handler
        def _invoke_sync() -> Any:
            with activate_attempt_scope(scope):
                return handler(call_arg) if has_input else handler()

        try:
            if timeout_sec is not None:
                ctx = copy_context()
                try:
                    return await asyncio.wait_for(asyncio.to_thread(ctx.run, _invoke_sync), timeout=timeout_sec)
                except asyncio.TimeoutError:
                    uctx.active_token = ""
                    scope.revoke()
                    raise _RuntimeDeadlineExceeded() from None
            return _invoke_sync()
        finally:
            scope.revoke()

    async def _run_stream_attempt(
        self,
        nir: NodeIR,
        op: Operator,
        exec_info: ExecutionInfo,
        has_input: bool,
        call_arg: Any,
        timeout_sec: float | None,
        gate: FencingGate,
        emitted_box: list[bool],
    ) -> Any:
        assert nir.stream is not None
        reducer = nir.stream.reducer
        with pure_stage_scope():
            acc = _reject_awaitable(reducer.initial(), f"StreamReducer.initial on {nir.id!r}")
        chunk_seq = 0
        deadline = (time.monotonic() + timeout_sec) if timeout_sec is not None else None
        chunk_contract = nir.contract.stream_chunk
        scope = create_attempt_scope(self.resources, exec_info)

        def _process_chunk(chunk: Any) -> None:
            nonlocal acc, chunk_seq
            if not gate.accept_chunk(exec_info.attempt_token):
                return
            val = chunk_contract.validate(chunk) if chunk_contract is not None else thaw(freeze(chunk))
            frozen_chunk = freeze(val)
            with pure_stage_scope():
                acc = _reject_awaitable(reducer.add(acc, val), f"StreamReducer.add on {nir.id!r}")
            seq = chunk_seq
            chunk_seq += 1
            emitted_box[0] = True
            if self.trace_mode == "full" or self.on_stream_chunk is not None:
                ev = TraceEvent(
                    invocation_id=self.invocation_id,
                    kind="stream_chunk",
                    node_id=nir.id,
                    occurrence_id=exec_info.occurrence_id,
                    unit_id=exec_info.unit_id,
                    attempt_no=exec_info.attempt_no,
                    attempt_token=exec_info.attempt_token,
                    operator_id=op.resolved_id,
                    operator_version=op.version,
                    chunk_seq=seq,
                    payload=frozen_chunk,
                )
                if self.trace_mode == "full":
                    self._emit_trace(ev)
                if self.on_stream_chunk is not None:
                    self.on_stream_chunk(ev)

        handler = op.handler
        if inspect.isasyncgenfunction(handler):
            with activate_attempt_scope(scope):
                agen: AsyncIterator[Any] = handler(call_arg) if has_input else handler()
            try:
                while True:
                    async def _next_step() -> Any:
                        with activate_attempt_scope(scope):
                            return await agen.__anext__()

                    step_task = asyncio.create_task(_next_step())
                    if deadline is not None:
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            step_task.cancel()
                            raise _RuntimeDeadlineExceeded()
                        done, _ = await asyncio.wait({step_task}, timeout=rem)
                        if step_task not in done:
                            step_task.cancel()
                            await asyncio.wait({step_task}, timeout=0.05)
                            raise _RuntimeDeadlineExceeded()
                        chunk = step_task.result()
                    else:
                        chunk = await step_task
                    _process_chunk(chunk)
            except StopAsyncIteration:
                pass
            finally:
                # Run async generator cleanup inside attempt scope, then revoke immediately (A05)
                aclose = getattr(agen, "aclose", None)
                if aclose is not None:
                    try:
                        with activate_attempt_scope(scope):
                            await asyncio.wait_for(aclose(), timeout=0.2)
                    except Exception:
                        pass
                scope.revoke()
        else:
            # Synchronous generator (compile/resolve rejects sync generator + timeout)
            with activate_attempt_scope(scope):
                gen: Iterator[Any] = handler(call_arg) if has_input else handler()
            try:
                while True:
                    with activate_attempt_scope(scope):
                        try:
                            chunk = next(gen)
                        except StopIteration:
                            break
                    _process_chunk(chunk)
            finally:
                close_fn = getattr(gen, "close", None)
                if close_fn is not None:
                    try:
                        with activate_attempt_scope(scope):
                            close_fn()
                    except Exception:
                        pass
                scope.revoke()

        meta = StreamMeta(
            invocation_id=self.invocation_id,
            occurrence_id=exec_info.occurrence_id,
            unit_id=exec_info.unit_id,
            attempt_no=exec_info.attempt_no,
            attempt_token=exec_info.attempt_token,
            operator_id=op.resolved_id,
            operator_version=op.version,
            chunk_count=chunk_seq,
        )
        with pure_stage_scope():
            final_out = _reject_awaitable(reducer.finish(acc, meta), f"StreamReducer.finish on {nir.id!r}")
        return final_out

    async def _execute_unit_attempt(
        self,
        nir: NodeIR,
        occurrence_id: str,
        iteration: int,
        uctx: _UnitExecCtx,
    ) -> tuple[str, Any]:
        """Run one attempt for a unit. Returns ('completed', frozen_result) or ('retry', backoff_sec)."""
        uctx.attempt_no += 1
        op = await self._resolve_operator(nir, uctx, occurrence_id)
        self._token_seq += 1
        attempt_token = f"t{self._token_seq}"
        # Gate stays unauthorized until P1 ACK (A04)
        uctx.active_token = ""

        def _on_reject(reason: str, stale_token: str) -> None:
            if self.trace_mode == "full":
                self._emit_trace(
                    TraceEvent(
                        invocation_id=self.invocation_id,
                        kind=reason,
                        node_id=nir.id,
                        occurrence_id=occurrence_id,
                        unit_id=uctx.unit_id,
                        attempt_no=uctx.attempt_no,
                        attempt_token=stale_token,
                        operator_id=op.resolved_id,
                        operator_version=op.version,
                    )
                )

        gate = FencingGate(uctx, _on_reject)
        if self.on_fencing_gate is not None:
            self.on_fencing_gate(uctx.unit_id, attempt_token, gate)

        # Commit P1 (authorize execution) — if P1 fails, gate is never authorized
        unit_state_p1 = UnitState(
            unit_id=uctx.unit_id,
            unit_index=uctx.unit_index,
            status="authorized",
            operator_id=op.resolved_id,
            operator_version=op.version,
            attempt_no=uctx.attempt_no,
            attempt_token=attempt_token,
        )

        def _t_p1(st: RuntimeState) -> RuntimeState:
            occ_cur = st.active_occurrences.get(occurrence_id)
            if occ_cur is None:
                occ_next = OccurrenceState(
                    occurrence_id=occurrence_id,
                    node_id=nir.id,
                    iteration=iteration,
                    status="active",
                    units=FrozenMap._wrap_owned({uctx.unit_id: unit_state_p1}),
                )
            else:
                occ_next = replace(
                    occ_cur,
                    units=occ_cur.units.with_updates({uctx.unit_id: unit_state_p1}, freeze_values=False),
                )
            return replace(
                st,
                active_occurrences=st.active_occurrences.with_updates({occurrence_id: occ_next}, freeze_values=False),
            )

        await self._commit_transition(
            "P1",
            _t_p1,
            node_id=nir.id,
            occurrence_id=occurrence_id,
            unit_id=uctx.unit_id,
            attempt_no=uctx.attempt_no,
            operator_id=op.resolved_id,
            operator_version=op.version,
        )

        # Authorize fencing gate ONLY AFTER P1 ACK (A04)
        uctx.active_token = attempt_token

        if self.trace_mode == "full":
            self._emit_trace(
                TraceEvent(
                    invocation_id=self.invocation_id,
                    kind="attempt_started",
                    node_id=nir.id,
                    occurrence_id=occurrence_id,
                    unit_id=uctx.unit_id,
                    attempt_no=uctx.attempt_no,
                    attempt_token=attempt_token,
                    operator_id=op.resolved_id,
                    operator_version=op.version,
                )
            )

        t0 = time.perf_counter()
        emitted_box = [False]

        # Phase 1: Business execution ONLY (CommitFailedError is NEVER caught here — A04)
        try:
            raw_out = await self._run_single_attempt(nir, op, uctx, occurrence_id, attempt_token, gate, emitted_box)
            validated = nir.unit_output_contract.validate(raw_out)
            frozen_out = freeze(validated)
            if not gate.accept_result(attempt_token):
                raise WorkflowError(f"Stale attempt {attempt_token} rejected by fencing.")
        except asyncio.CancelledError:
            uctx.active_token = ""
            raise
        except Exception as exc:
            # Immediately revoke gate BEFORE P5 / backoff / next resolve (A04)
            uctx.active_token = ""
            dur_ms = (time.perf_counter() - t0) * 1000.0
            is_runtime_timeout = isinstance(exc, _RuntimeDeadlineExceeded)
            max_attempts = nir.retry.max_attempts if nir.retry is not None else 1
            backoff = nir.retry.backoff_seconds if nir.retry is not None else 0.0
            stream_blocks_retry = emitted_box[0] and nir.stream is not None and not nir.stream.retry_after_emit

            if is_runtime_timeout and not nir.replay_safe:
                outcome_kind = "unknown"
                can_retry = False
                final_exc: Exception = UnknownOutcomeError(
                    f"Node {nir.id!r} unit {uctx.unit_id} timed out with replay_safe=False; auto-retry forbidden."
                )
            elif is_runtime_timeout:
                outcome_kind = "timeout"
                can_retry = (uctx.attempt_no < max_attempts) and not stream_blocks_retry
                sec_str = f"{nir.timeout.seconds}s" if nir.timeout is not None else "deadline"
                final_exc = TimeoutError(f"Node {nir.id!r} unit {uctx.unit_id} timed out after {sec_str}.")
            else:
                outcome_kind = "failed"
                retry_on = nir.retry.retry_on if nir.retry is not None else ()
                can_retry = (
                    nir.retry is not None
                    and uctx.attempt_no < max_attempts
                    and isinstance(exc, retry_on)
                    and not stream_blocks_retry
                )
                final_exc = exc

            uctx.history.append(
                AttemptSummary(
                    attempt_no=uctx.attempt_no,
                    operator_id=op.resolved_id,
                    operator_version=op.version,
                    outcome=outcome_kind,
                    error_type=type(final_exc).__name__,
                    error_message=str(final_exc),
                    stream_emitted=emitted_box[0],
                )
            )
            if self.trace_mode == "full":
                self._emit_trace(
                    TraceEvent(
                        invocation_id=self.invocation_id,
                        kind="attempt_timeout" if is_runtime_timeout else "attempt_failed",
                        node_id=nir.id,
                        occurrence_id=occurrence_id,
                        unit_id=uctx.unit_id,
                        attempt_no=uctx.attempt_no,
                        attempt_token=attempt_token,
                        operator_id=op.resolved_id,
                        operator_version=op.version,
                        duration_ms=dur_ms,
                        payload=str(final_exc),
                    )
                )

            next_status = "retry_due" if can_retry else ("unknown" if outcome_kind == "unknown" else "failed")
            unit_p5 = replace(unit_state_p1, status=next_status, error=str(final_exc))

            def _t_p5(st: RuntimeState) -> RuntimeState:
                occ_cur2 = st.active_occurrences[occurrence_id]
                occ_p5 = replace(
                    occ_cur2,
                    units=occ_cur2.units.with_updates({uctx.unit_id: unit_p5}, freeze_values=False),
                )
                return replace(
                    st,
                    active_occurrences=st.active_occurrences.with_updates({occurrence_id: occ_p5}, freeze_values=False),
                )

            # Commit P5 FIRST, then dispatch non-blocking observe() (A03)
            await self._commit_transition(
                "P5",
                _t_p5,
                node_id=nir.id,
                occurrence_id=occurrence_id,
                unit_id=uctx.unit_id,
                attempt_no=uctx.attempt_no,
                operator_id=op.resolved_id,
                operator_version=op.version,
            )
            self._schedule_resolver_observe(
                nir,
                AttemptOutcome(
                    invocation_id=self.invocation_id,
                    node_id=nir.id,
                    occurrence_id=occurrence_id,
                    unit_id=uctx.unit_id,
                    attempt_no=uctx.attempt_no,
                    operator_id=op.resolved_id,
                    operator_version=op.version,
                    outcome=outcome_kind,
                    duration_ms=dur_ms,
                    error_type=type(final_exc).__name__,
                    stream_emitted=emitted_box[0],
                ),
            )

            if can_retry:
                return "retry", backoff
            uctx.settled = True
            raise final_exc from exc

        # Phase 2: Business succeeded — commit P2 outside business try/except so CommitFailedError never retries business (A04)
        dur_ms = (time.perf_counter() - t0) * 1000.0
        uctx.settled = True
        uctx.active_token = ""

        if not nir.merge_p2_p6:
            unit_done = replace(unit_state_p1, status="completed", result=frozen_out)

            def _t_p2(st: RuntimeState) -> RuntimeState:
                occ_cur2 = st.active_occurrences[occurrence_id]
                occ_done = replace(
                    occ_cur2,
                    units=occ_cur2.units.with_updates({uctx.unit_id: unit_done}, freeze_values=False),
                )
                return replace(
                    st,
                    active_occurrences=st.active_occurrences.with_updates({occurrence_id: occ_done}, freeze_values=False),
                )

            await self._commit_transition(
                "P2",
                _t_p2,
                node_id=nir.id,
                occurrence_id=occurrence_id,
                unit_id=uctx.unit_id,
                attempt_no=uctx.attempt_no,
                operator_id=op.resolved_id,
                operator_version=op.version,
            )

        if self.trace_mode == "full":
            self._emit_trace(
                TraceEvent(
                    invocation_id=self.invocation_id,
                    kind="attempt_completed",
                    node_id=nir.id,
                    occurrence_id=occurrence_id,
                    unit_id=uctx.unit_id,
                    attempt_no=uctx.attempt_no,
                    attempt_token=attempt_token,
                    operator_id=op.resolved_id,
                    operator_version=op.version,
                    duration_ms=dur_ms,
                )
            )
        # Non-blocking observe strictly AFTER P2 commit (A03)
        self._schedule_resolver_observe(
            nir,
            AttemptOutcome(
                invocation_id=self.invocation_id,
                node_id=nir.id,
                occurrence_id=occurrence_id,
                unit_id=uctx.unit_id,
                attempt_no=uctx.attempt_no,
                operator_id=op.resolved_id,
                operator_version=op.version,
                outcome="completed",
                duration_ms=dur_ms,
                stream_emitted=emitted_box[0],
            ),
        )
        return "completed", frozen_out

    async def _run_map_units(
        self,
        nir: NodeIR,
        occurrence_id: str,
        iteration: int,
        unit_inputs: tuple[Any, ...],
    ) -> list[Any]:
        """Bounded concurrency Map (max_parallelism = max active attempts; backoff does not hold a slot).

        Fail-fast: on first terminal unit failure, cancels sibling worker tasks and cleans up pending timers (A06).
        """
        assert nir.map is not None
        total = len(unit_inputs)
        if total == 0:
            return []

        results: list[Any] = [None] * total
        max_par = min(nir.map.max_parallelism, total)
        next_idx = 0
        completed = 0
        ready: asyncio.Queue[_UnitExecCtx | None] = asyncio.Queue()
        pending_timers: set[asyncio.TimerHandle] = set()
        first_error: BaseException | None = None
        workers: list[asyncio.Task[None]] = []
        loop = asyncio.get_running_loop()

        def _enqueue_next() -> bool:
            nonlocal next_idx
            if next_idx >= total or first_error is not None:
                return False
            idx = next_idx
            next_idx += 1
            ready.put_nowait(_UnitExecCtx(unit_id=f"u{idx}", unit_index=idx, unit_input=unit_inputs[idx]))
            return True

        for _ in range(max_par):
            _enqueue_next()

        async def _worker() -> None:
            nonlocal completed, first_error
            while True:
                uctx = await ready.get()
                if uctx is None or first_error is not None:
                    return
                try:
                    status, payload = await self._execute_unit_attempt(nir, occurrence_id, iteration, uctx)
                    if status == "completed":
                        results[uctx.unit_index] = payload
                        completed += 1
                        if completed == total:
                            for _ in range(max_par):
                                ready.put_nowait(None)
                        else:
                            _enqueue_next()
                    else:
                        backoff = float(payload)
                        _enqueue_next()
                        if backoff > 0:
                            def _requeue(ctx: _UnitExecCtx = uctx) -> None:
                                if first_error is None:
                                    ready.put_nowait(ctx)
                            handle = loop.call_later(backoff, _requeue)
                            pending_timers.add(handle)
                        else:
                            ready.put_nowait(uctx)
                except asyncio.CancelledError:
                    raise
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
                        # Fail-fast: cancel all running sibling workers immediately (A06)
                        cur_task = asyncio.current_task()
                        for w in workers:
                            if w is not cur_task and not w.done():
                                w.cancel()
                    for _ in range(max_par):
                        ready.put_nowait(None)
                    return

        workers = [asyncio.create_task(_worker()) for _ in range(max_par)]
        try:
            await asyncio.gather(*workers, return_exceptions=True)
        finally:
            for h in pending_timers:
                h.cancel()
            for w in workers:
                if not w.done():
                    w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

        if first_error is not None:
            raise first_error
        return results

    async def _run_occurrence(self, scope: str, node_id: str, incoming_payloads: dict[str, Any]) -> None:
        nir = self.ir.nodes[node_id]
        self.steps += 1
        if self.steps > self.ir.max_steps:
            raise WorkflowError(f"Workflow exceeded max_steps ({self.ir.max_steps}).")

        self._occ_seq += 1
        iteration = self._loop_iter.get(nir.loop_id, 0) if nir.loop_id is not None else 0
        occurrence_id = f"{node_id}#{self._occ_seq}"
        base_versions = dict(self.state.context_versions)

        # 1. Pure input_mapping (evaluated once per occurrence, frozen into canonical value — A01)
        frozen_selected: Any = None
        try:
            if nir.selected_input_contract is not None:
                incoming_frozen = FrozenMap._wrap_owned(incoming_payloads)
                with pure_stage_scope():
                    if callable(nir.input_mapping):
                        raw_in = _reject_awaitable(
                            nir.input_mapping(
                                MappingView(
                                    context=self.state.context,
                                    incoming=incoming_frozen,
                                    invocation_input=self.invocation_input,
                                )
                            ),
                            f"Node {nir.id!r} input_mapping",
                        )
                    else:
                        raw_in = _eval_template(
                            nir.input_mapping,
                            context=self.state.context,
                            incoming=incoming_frozen,
                            invocation_input=self.invocation_input,
                        )
                validated_in = nir.selected_input_contract.validate(raw_in)
                frozen_selected = freeze(validated_in)

            # 2. Unified Unit execution (Single = 1 Unit, Map = N Units)
            if nir.map is not None:
                unit_inputs_frozen = tuple(frozen_selected)
                unit_outputs = await self._run_map_units(nir, occurrence_id, iteration, unit_inputs_frozen)
                if nir.map.aggregate is not None:
                    with pure_stage_scope():
                        raw_node_out = _reject_awaitable(
                            nir.map.aggregate(
                                AggregationView(
                                    inputs=unit_inputs_frozen,
                                    outputs=tuple(unit_outputs),
                                    context=self.state.context,
                                )
                            ),
                            f"Node {nir.id!r} map.aggregate",
                        )
                    node_output = freeze(nir.node_output_contract.validate(raw_node_out))
                else:
                    node_output = freeze(unit_outputs)
            else:
                uctx = _UnitExecCtx(unit_id="u0", unit_index=0, unit_input=frozen_selected)
                while True:
                    status, payload = await self._execute_unit_attempt(nir, occurrence_id, iteration, uctx)
                    if status == "completed":
                        node_output = payload
                        break
                    backoff = float(payload)
                    if backoff > 0:
                        await asyncio.sleep(backoff)

            # 3. Pure output_binding + atomic P6 Finalize (or merged P2+P6)
            updates: dict[str, Any] = {}
            deletes: set[str] = set()
            if nir.output_binding is not None:
                with pure_stage_scope():
                    if callable(nir.output_binding):
                        bound = _reject_awaitable(
                            nir.output_binding(OutputView(result=node_output, context=self.state.context)),
                            f"Node {nir.id!r} output_binding",
                        )
                    else:
                        bound = _eval_template(
                            nir.output_binding,
                            context=self.state.context,
                            incoming=EMPTY_MAP,
                            invocation_input=self.invocation_input,
                            result=node_output,
                        )
                if bound is not None:
                    if not isinstance(bound, Mapping):
                        raise MappingError(f"Node {nir.id!r} output_binding must return a Mapping or None.")
                    for k, v in bound.items():
                        if not isinstance(k, str):
                            raise MappingError(f"Context key must be str, got {type(k).__name__}.")
                        if v is DELETE:
                            deletes.add(k)
                        else:
                            updates[k] = v

            edge_evals: list[tuple[EdgeIR, bool]] = []

            def _t_p6(st: RuntimeState) -> RuntimeState:
                new_ctx, new_vers = apply_context_updates(st, updates, deletes, base_versions)
                edge_evals.clear()
                with pure_stage_scope():
                    cview = ConditionView(result=node_output, context=new_ctx, error=None)
                    for edge in self.ir.outgoing[node_id]:
                        if edge.on != "complete":
                            edge_evals.append((edge, False))
                        elif edge.condition is None:
                            edge_evals.append((edge, True))
                        else:
                            cond_res = _reject_awaitable(edge.condition(cview), f"Edge {edge.id!r} condition")
                            edge_evals.append((edge, bool(cond_res)))
                pruned_occs = st.active_occurrences.with_updates({}, {occurrence_id}, freeze_values=False)
                return replace(st, context=new_ctx, context_versions=new_vers, active_occurrences=pruned_occs)

            commit_kind: CommitKind = "P2+P6" if nir.merge_p2_p6 else "P6"
            await self._commit_transition(
                commit_kind,
                _t_p6,
                node_id=nir.id,
                occurrence_id=occurrence_id,
                unit_id="u0" if nir.merge_p2_p6 else None,
            )

            # Publish downstream decisions ONLY AFTER P6 commit succeeds
            if node_id in self.ir.exit_nodes and not any(sel for _, sel in edge_evals):
                self._exit_outputs.append((node_id, node_output))
            pending_checks: list[tuple[str, str]] = []
            for edge, is_sel in edge_evals:
                src_loop = nir.loop_id
                tgt_loop = self.ir.nodes[edge.target].loop_id
                if src_loop is not None and tgt_loop is None and not is_sel:
                    continue
                target_scope = self._scope_for_edge(scope, edge)
                self._record_edge_decision(
                    target_scope,
                    edge.id,
                    "selected" if is_sel else "not_selected",
                    node_output if is_sel else None,
                )
                pending_checks.append((target_scope, edge.target))
            for target_scope, target_node in pending_checks:
                self._check_node_ready(target_scope, target_node)

        except Exception as exc:
            error_edges = [e for e in self.ir.outgoing[node_id] if e.on == "error"]
            if error_edges and not isinstance(exc, CommitFailedError):
                selected_err_edges: list[EdgeIR] = []
                with pure_stage_scope():
                    cview = ConditionView(result=None, context=self.state.context, error=exc)
                    for e in error_edges:
                        if e.condition is None:
                            selected_err_edges.append(e)
                        else:
                            cond_res = _reject_awaitable(e.condition(cview), f"Edge {e.id!r} condition")
                            if bool(cond_res):
                                selected_err_edges.append(e)
                if selected_err_edges:
                    err_payload = freeze({"error_type": type(exc).__name__, "message": str(exc), "node_id": node_id})

                    def _t_err_p6(st: RuntimeState) -> RuntimeState:
                        pruned_occs = st.active_occurrences.with_updates({}, {occurrence_id}, freeze_values=False)
                        return replace(st, active_occurrences=pruned_occs)

                    await self._commit_transition("P6", _t_err_p6, node_id=node_id, occurrence_id=occurrence_id)
                    sel_ids = {e.id for e in selected_err_edges}
                    pending_checks = []
                    for edge in self.ir.outgoing[node_id]:
                        is_sel = edge.id in sel_ids
                        target_scope = self._scope_for_edge(scope, edge)
                        self._record_edge_decision(
                            target_scope,
                            edge.id,
                            "selected" if is_sel else "not_selected",
                            err_payload if is_sel else None,
                        )
                        pending_checks.append((target_scope, edge.target))
                    for target_scope, target_node in pending_checks:
                        self._check_node_ready(target_scope, target_node)
                    return
            raise

    def _spawn_ready(self) -> None:
        while self._ready_queue and self._fatal_error is None:
            scope, node_id, inc = self._ready_queue.popleft()
            task = asyncio.create_task(self._run_occurrence(scope, node_id, inc))
            self._running_tasks.add(task)
            task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        self._running_tasks.discard(task)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None and self._fatal_error is None:
                self._fatal_error = exc
                for t in list(self._running_tasks):
                    t.cancel()
        if self._fatal_error is None:
            self._spawn_ready()
        if not self._running_tasks and (not self._ready_queue or self._fatal_error is not None):
            self._done_event.set()

    async def _cleanup_background_tasks(self) -> None:
        for t in list(self._running_tasks):
            if not t.done():
                t.cancel()
        if self._running_tasks:
            await asyncio.gather(*list(self._running_tasks), return_exceptions=True)
            self._running_tasks.clear()
        for t in list(self._observe_tasks):
            if not t.done():
                t.cancel()
        if self._observe_tasks:
            await asyncio.gather(*list(self._observe_tasks), return_exceptions=True)
            self._observe_tasks.clear()

    async def run(self) -> RunResult:
        # P0: Create invocation
        await self._commit_transition("P0", lambda st: st)

        entry_nir = self.ir.nodes[self.ir.entry]
        if entry_nir.is_loop_header and entry_nir.loop_id is not None:
            self._start_loop_iteration(self.ir.loops[entry_nir.loop_id], {})
        else:
            self._node_handled[""].add(self.ir.entry)
            self._ready_queue.append(("", self.ir.entry, {}))

        self._spawn_ready()
        try:
            await self._done_event.wait()
        except asyncio.CancelledError:
            self._ready_queue.clear()
            await self._cleanup_background_tasks()
            raise

        await self._cleanup_background_tasks()

        if self._fatal_error is not None:
            err = self._fatal_error
            if not isinstance(err, CommitFailedError):
                try:
                    await self._commit_transition(
                        "P8",
                        lambda st: replace(st, status="failed", error=f"{type(err).__name__}: {err}"),
                    )
                except CommitFailedError:
                    pass
            raise err

        for scope_name, decisions in self._edge_decisions.items():
            if any(status == "selected" for status, _ in decisions.values()):
                err = WorkflowDeadlockError(
                    f"Unresolved conditional join in scope {scope_name!r}; pending selected edges: {sorted(decisions)}."
                )
                await self._commit_transition("P8", lambda st: replace(st, status="failed", error=str(err)))
                raise err

        if not self._exit_outputs:
            err = WorkflowDeadlockError("Workflow terminated without reaching any exit node.")
            await self._commit_transition("P8", lambda st: replace(st, status="failed", error=str(err)))
            raise err

        final_output = self._exit_outputs[-1][1]
        await self._commit_transition(
            "P8",
            lambda st: replace(st, status="completed", output=final_output, active_occurrences=EMPTY_MAP),
        )

        return RunResult(
            invocation_id=self.invocation_id,
            status="completed",
            output=thaw(final_output),
            context=self.state.context,
            state=self.state,
            commit_count=self.commit_count,
            steps=self.steps,
            traces=tuple(self.traces),
        )


class Runtime:
    """Single-process in-memory Core Runtime supporting concurrent Invocations."""

    def __init__(
        self,
        *,
        store: CommitStore | None = None,
        resolver: ExecutableResolver | None = None,
        trace_mode: TraceMode = "full",
    ) -> None:
        self.store = store if store is not None else InMemoryCommitStore()
        self.resolver = resolver
        self.trace_mode = trace_mode

    def compile(self, workflow: Workflow) -> WorkflowIR:
        return compile_workflow(workflow)

    async def run(
        self,
        workflow: Workflow | WorkflowIR,
        input_data: Any = None,
        *,
        invocation_id: str | None = None,
        initial_context: Mapping[str, Any] | None = None,
        resources: Mapping[str, Any] | None = None,
        resolver: ExecutableResolver | None = None,
        store: CommitStore | None = None,
        trace_mode: TraceMode | None = None,
        on_stream_chunk: Callable[[TraceEvent], None] | None = None,
        on_fencing_gate: Callable[[str, str, FencingGate], None] | None = None,
    ) -> RunResult:
        ir = workflow if isinstance(workflow, WorkflowIR) else compile_workflow(workflow)
        inv_id = invocation_id or f"inv-{uuid.uuid4().hex[:10]}"
        runner = _InvocationRunner(
            ir=ir,
            invocation_id=inv_id,
            invocation_input=input_data,
            initial_context=initial_context or {},
            resources=resources or {},
            resolver=resolver if resolver is not None else self.resolver,
            store=store if store is not None else self.store,
            trace_mode=trace_mode if trace_mode is not None else self.trace_mode,
            on_stream_chunk=on_stream_chunk,
            on_fencing_gate=on_fencing_gate,
        )
        return await runner.run()
