"""Public facade and process-local assembly for the standalone V2 Core."""

from __future__ import annotations

from ..runtime.inline import runtime_call

from ._signals import SignalRuntime
from ._waits import WaitRuntime
from ._user_events import UserEventRuntime
from ._pause import PauseRuntime
from ._recovery import TerminalRecoveryRuntime
from ._residency import ResidencyRuntime
from ..runtime.events import WaitRequested, CommandAwakened, GraphResumed
from ..commands import SignalReceipt, SignalBatch, SelectResult
from ..commands.signals import SendSignalRequest
from ..runtime.signals import SignalAccepted, SignalReceiptReleased, validate_signal_workflow
from ..commands import Wait
from ..commands import CancelRequest, CancelReceipt, TimerResult
from ..runtime.events import CancellationRequested
from ..commands import CommandIR, RuntimeHandle, RuntimeObservation, RuntimeWait, ResumeRequest, ResumeReceipt
from ..runtime.events import ResumeReceiptReleased
from ..runtime.state import child_input_digest
from ..commands.models import SYSTEM_COMMAND_IDS
from dataclasses import asdict

import asyncio
from contextlib import AbstractAsyncContextManager, asynccontextmanager
import math
import threading
import warnings
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import Future
from dataclasses import replace
from typing import cast, get_args
from uuid import uuid4

from ..compiler import WorkflowCompiler, WorkflowDefinitionSnapshot
from ..errors import RuntimeTransitionError
from ..executor import CapabilityResolver, NodeExecutor, WorkflowExecutor
from ..runtime.events import OperatorCallFailed
from ..sinks import RuntimeEventSink, UserEventSink
from ..operators import Operator, OperatorRegistry
from ..runtime.clocks import unix_time_us
from ..runtime import (
    ChildInvocationPhaseChanged,
    ChildInvocationPlanned,
    RuntimeRepository,
    InMemoryUserEventJournal,
    InvocationCancelled,
    InvocationFailed,
    InvocationCompleted,
    InvocationSettling,
    ChildCompacted,
    ChildResult,
    RuntimeGraphCheckpoint,
    RecoveryApplied,
    RecoverySource,
    InvocationState,
    InvocationStarted,
    NodeCompleted,
    NodeFailed,
    RuntimeErrorInfo,
    RuntimeEvent,
    RuntimeState,
    SessionOpened,
    TaskRuntime,
    UserEvent,
    WaitResumed,
    thaw,
)
from ..scheduler import Scheduler
from ..workflow import Capability, InvocationRef, Workflow, WorkflowIR
from .models import (
    AppCheckpoint,
    CheckpointLoadResult,
    InvocationResult,
    InvocationControlSnapshot,
    InvocationStatus,
    InvocationSubmission,
    InvocationWait,
)

from .runtime_loop import RuntimeLoop
from ._graph_gate import GraphGate


class AutoAgentApp(SignalRuntime, WaitRuntime, UserEventRuntime, PauseRuntime, TerminalRecoveryRuntime, ResidencyRuntime):
    """Compile and execute Workflows while retaining only current Runtime State."""

    def __init__(
        self,
        *,
        max_operator_concurrency: int = 32,
        capability_resolvers: Mapping[str, CapabilityResolver] | None = None,
        runtime_repository: RuntimeRepository | None = None,
        runtime_event_sink: RuntimeEventSink | None = None,
        user_event_sink: UserEventSink | None = None,
        user_event_journal: InMemoryUserEventJournal | None = None,
        scheduler: Scheduler | None = None,
        node_executor: NodeExecutor | None = None,
        clock_us: Callable[[], int] | None = None,
        operator_registry: OperatorRegistry | None = None,
        runtime_lifespan: Callable[[], AbstractAsyncContextManager] | None = None,
    ) -> None:
        _positive_integer(max_operator_concurrency, "max_operator_concurrency")
        self._compiler = WorkflowCompiler()
        self._workflows: dict[str, WorkflowIR] = {}
        self._workflow_definition_snapshots: dict[
            str, WorkflowDefinitionSnapshot
        ] = {}
        self._latest_workflow_revision: dict[str, str] = {}
        self._repository = runtime_repository or RuntimeRepository(sink=runtime_event_sink)
        if runtime_repository is not None and runtime_event_sink is not None:
            if not isinstance(runtime_repository, RuntimeRepository):
                raise TypeError("Configure the sink on the custom RuntimeRepository.")
            runtime_repository.sink = runtime_event_sink
        self._user_event_sink = user_event_sink
        self._user_event_sink_errors: dict[str, BaseException] = {}
        self._user_event_journal = user_event_journal or InMemoryUserEventJournal()
        self._init_user_events()
        self._scheduler = scheduler or Scheduler()
        if (
            node_executor is not None
            and node_executor.max_operator_concurrency > max_operator_concurrency
        ):
            raise ValueError(
                "Injected NodeExecutor concurrency cannot exceed the App limit."
            )
        self._owns_node_executor = node_executor is None
        self._node_executor = node_executor or NodeExecutor(
            max_operator_concurrency=max_operator_concurrency
        )
        self._clock_us = clock_us or unix_time_us
        self._operator_registry = operator_registry or OperatorRegistry()
        self._capability_resolvers = dict(capability_resolvers or {})
        for capability_id, resolver in self._capability_resolvers.items():
            self._validate_resolver(capability_id, resolver)
        self._task_runtime = TaskRuntime()
        self._init_wait_runtime()
        self._workflow_executor = WorkflowExecutor(
            repository=self._repository,
            node_executor=self._node_executor,  # type: ignore[arg-type]
            task_runtime=self._task_runtime,
            operator_registry=self._operator_registry,
            emit=self._emit_executor_event,
            child_admission=self._child_admission,
            emit_user=self._emit_user,
            flush_user_events=self._flush_user_events,
            start_child=self._start_drive,
            ensure_child_durable=self._ensure_child_durable,
            capability_resolvers=self._capability_resolvers,
            suspend_command=self._suspend_command,
            clock_us=self._clock_us,
            status_runtime=self._status_runtime,
            send_signal_runtime=self._send_signal_runtime,
            receive_signal_runtime=self._receive_signal_runtime,
            has_signal_runtime=self._has_signal_runtime,
            release_signal=self._release_signal,
            cancel_runtime=self._cancel_runtime,
            resume_runtime=self._resume_runtime,
            release_resume=self._release_resume,
            runtime_identity=self._runtime_identity,
            workflow_lookup=self._resolve_workflow,
            node_admission=self._node_admission,
            dispatch_blocked=self._graph_is_paused,
        )
        self._runtime_loop = RuntimeLoop()
        self._runtime_lifespan = runtime_lifespan
        self._runtime_resource_context = None
        self._runtime_resource_error = None
        self._runtime_resource_lock = asyncio.Lock()
        self._admission_retirements: dict[str, tuple[str, tuple[str, ...], tuple[str, ...]]] = {}
        self._graph_gates: dict[str, GraphGate] = {}
        self._session_transition_locks: dict[str, asyncio.Lock] = {}
        self._recovering: dict[str, set[str]] = {}
        self._graph_controls: dict[str, int] = {}
        self._pause_operations: dict[str, asyncio.Task] = {}
        self._pause_fences: set[str] = set()
        self._command_cancel_tasks = {}
        self._boundary_events: dict[str, asyncio.Event] = defaultdict(asyncio.Event)
        self._boundary_revisions: dict[str, int] = {}
        self._drive_errors: dict[str, BaseException] = {}
        # Durable ownership remains in parent Runtime State.  This transient
        # reverse index makes the hot Child -> Root lookup proportional to
        # graph depth instead of rescanning every plan in the App.
        self._child_owners: dict[str, tuple[str, str, int, str]] = {}
        self._rebuild_child_owners()
        # A Session may replace a terminal Invocation only after every public
        # call that is delivering that Invocation's stable boundary has
        # returned.  Without this transient lease, a concurrent new invoke can
        # replace the State between InvocationCompleted and _result().
        self._result_leases: dict[str, int] = {}
        self._residency_sizes = {}
        self._close_lock = threading.Lock()
        self._close_future: Future[AppCheckpoint | None] | None = None
        self._closing = False
        self._closed = False
        self._closed_checkpoint: AppCheckpoint | None = None

    # ------------------------------------------------------------------
    # Definition and implementation registries

    async def aprepare(self) -> None:
        """Initialize optional resources on the same loop as async Operators."""
        await self._await(self._submit(self._prepare_resources()))

    async def _prepare_resources(self) -> None:
        async with self._runtime_resource_lock:
            if self._runtime_resource_context is None and self._runtime_lifespan is not None:
                context = self._runtime_lifespan()
                await context.__aenter__()
                self._runtime_resource_context = context

    def register_workflow(self, workflow: Workflow) -> WorkflowIR:
        with self._close_lock:
            self._ensure_open()
            return self._compile_and_register(workflow)

    async def aregister_workflow(self, workflow: Workflow) -> WorkflowIR:
        """Publish a definition on the Runtime loop between scheduling turns."""
        async def register():
            return self.register_workflow(workflow)
        return await self._await(self._submit(register()))

    def _compile_and_register(self, workflow: Workflow) -> WorkflowIR:
        compiled = self._compiler.compile(workflow).require_workflow_ir()
        self._register_ir(compiled)
        return compiled

    def workflow_definition_snapshot(
        self, workflow_id_or_revision_id: str
    ) -> WorkflowDefinitionSnapshot:
        with self._close_lock:
            self._ensure_open()
            revision_id = self._latest_workflow_revision.get(
                workflow_id_or_revision_id, workflow_id_or_revision_id
            )
            snapshot = self._workflow_definition_snapshots.get(revision_id)
            if snapshot is None:
                raise RuntimeTransitionError(
                    "WORKFLOW_NOT_REGISTERED",
                    f"Workflow {workflow_id_or_revision_id!r} is not registered.",
                )
            return snapshot

    @property
    def operator_registry(self) -> OperatorRegistry:
        return self._operator_registry

    @property
    def user_event_sink_error(self) -> BaseException | None:
        """Return the first independent User Event delivery failure, if any."""

        return next(iter(self._user_event_sink_errors.values()), None)

    @property
    def user_event_sink_errors(self) -> Mapping[str, BaseException]:
        """Return failed User Event streams keyed by Invocation id."""

        return dict(self._user_event_sink_errors)

    def register_capability(self, capability: Capability) -> Capability:
        with self._close_lock:
            self._ensure_open()
            self._operator_registry.bind_capabilities((capability,))
            return capability

    @staticmethod
    def _validate_resolver(capability_id, resolver):
        if not isinstance(capability_id, str) or not capability_id.strip():
            raise ValueError("Capability id cannot be empty.")
        if not callable(resolver):
            raise TypeError("Capability resolver must be callable.")

    def register_capability_resolver(self, capability_id: str, resolver: CapabilityResolver) -> None:
        """Register one Capability strategy before Runtime admission."""
        with self._close_lock:
            self._ensure_open()
            self._validate_resolver(capability_id, resolver)
            if capability_id in self._capability_resolvers:
                raise ValueError(f"Resolver already registered for {capability_id!r}.")
            self._capability_resolvers[capability_id] = resolver

    def register_operator(
        self,
        operator: Operator | Callable[..., object],
        *,
        capability_id: str,
        operator_id: str | None = None,
        priority: int = 0,
        enabled: bool = True,
        default: bool = False,
    ) -> Operator:
        with self._close_lock:
            self._ensure_open()
            compiled = operator if isinstance(operator, Operator) else Operator(
                operator, id=operator_id
            )
            return self._operator_registry.register(
                compiled,
                capability_id=capability_id,
                priority=priority,
                enabled=enabled,
                default=default,
            )

    def set_operator_enabled(self, operator_id: str, enabled: bool) -> None:
        with self._close_lock:
            self._ensure_open()
            self._operator_registry.set_enabled(operator_id, enabled)

    # ------------------------------------------------------------------
    # Invocation API

    def invoke(
        self,
        workflow: Workflow | str,
        value: object,
        *,
        session_id: str | None = None,
        session_context: dict[str, object] | None = None,
        entry_node_id: str | None = None,
    ) -> InvocationResult:
        return self._run(
            self._invoke(
                workflow,
                value,
                session_id=session_id,
                session_context=session_context,
                entry_node_id=entry_node_id,
                wait_for_boundary=True,
            )
        )

    async def ainvoke(
        self,
        workflow: Workflow | str,
        value: object,
        *,
        session_id: str | None = None,
        session_context: dict[str, object] | None = None,
        entry_node_id: str | None = None,
    ) -> InvocationResult:
        return await self._await(
            self._submit(
                self._invoke(
                    workflow,
                    value,
                    session_id=session_id,
                    session_context=session_context,
                    entry_node_id=entry_node_id,
                    wait_for_boundary=True,
                )
            )
        )

    def submit_invoke(
        self,
        workflow: Workflow | str,
        value: object,
        *,
        session_id: str | None = None,
        session_context: dict[str, object] | None = None,
        entry_node_id: str | None = None,
    ) -> InvocationSubmission:
        return self._run(
            self._invoke(
                workflow,
                value,
                session_id=session_id,
                session_context=session_context,
                entry_node_id=entry_node_id,
                wait_for_boundary=False,
            )
        )

    async def asubmit_invoke(
        self,
        workflow: Workflow | str,
        value: object,
        *,
        session_id: str | None = None,
        session_context: dict[str, object] | None = None,
        entry_node_id: str | None = None,
        before_start: Callable[[InvocationRef], Awaitable[None]] | None = None,
    ) -> InvocationSubmission:
        """Submit an Invocation, optionally recording its identity before its start event."""
        return await self._await(
            self._submit(
                self._invoke(
                    workflow,
                    value,
                    session_id=session_id,
                    session_context=session_context,
                    entry_node_id=entry_node_id,
                    wait_for_boundary=False,
                    before_start=before_start,
                )
            )
        )


    def status(
        self, ref: InvocationRef
    ) -> InvocationResult:
        """Read the current state of an exact Invocation without waiting."""

        return self._run(self._status(ref))

    async def astatus(
        self, ref: InvocationRef
    ) -> InvocationResult:
        """Asynchronously read an exact Invocation without waiting."""

        return await self._await(self._submit(self._status(ref)))

    def control_snapshot(self, ref: InvocationRef) -> InvocationControlSnapshot:
        """Read control metadata without materializing any business values."""
        return self._run(self._control_snapshot(ref))

    async def acontrol_snapshot(self, ref: InvocationRef) -> InvocationControlSnapshot:
        """Read a Root graph boundary without taking a result/residency lease."""
        return await self._await(self._submit(self._control_snapshot(ref)))

    async def _control_snapshot(self, ref: InvocationRef) -> InvocationControlSnapshot:
        ref = self._control_ref(ref)
        current = self._state_for_ref(ref).invocation
        boundary, settled, interrupted = self._graph_boundary_state(ref)
        return InvocationControlSnapshot(ref, current.status, current.control_state,
            current.pending_outcome, self._repository.state(ref.session_id).sequence,
            settled, boundary, interrupted, self._boundary_revisions.get(ref.session_id,0), self._graph_version(ref.session_id))

    async def await_control_change(self, ref: InvocationRef, revision: int, *, timeout: float = 1,
                                   until: str = 'change') -> None:
        """Wait for a change or stable boundary without materializing result values."""
        if isinstance(timeout,bool) or not isinstance(timeout,(int,float)) or not math.isfinite(timeout) or timeout<=0:
            raise ValueError("timeout must be finite and positive.")
        if until not in ('change','boundary','terminal'):
            raise ValueError('until must be change, boundary or terminal.')
        await self._await(self._submit(self._wait_control_change(ref,revision,timeout,until)))

    async def _wait_control_change(self, ref, revision, timeout, until):
        self._state_for_ref(ref)
        event = self._boundary_events[ref.session_id]
        deadline=asyncio.get_running_loop().time()+timeout
        while True:
            event.clear()
            snapshot=await self._control_snapshot(ref)
            if snapshot.needs_recovery or (until=='change' and snapshot.revision!=revision) or snapshot.settled or (until=='boundary' and snapshot.at_boundary):
                return
            remaining=deadline-asyncio.get_running_loop().time()
            if remaining<=0:return
            try: await asyncio.wait_for(event.wait(),remaining)
            except TimeoutError:return

    def join(
        self,
        ref: InvocationRef,
        timeout: float | None = None,
    ) -> InvocationResult:
        """Join a submitted Invocation at its next stable boundary.

        A timeout raises ``TimeoutError`` without cancelling the Invocation.
        """

        return self._run(self._join(ref, timeout))

    async def ajoin(
        self,
        ref: InvocationRef,
        timeout: float | None = None,
    ) -> InvocationResult:
        """Asynchronously join without cancelling the Invocation on timeout."""

        return await self._await(self._submit(self._join(ref, timeout)))

    def resume(
        self,
        ref: InvocationRef,
        wait_id: str,
        response: object,
    ) -> InvocationResult:
        return self._run(
            self._resume(ref, wait_id, response, wait_for_boundary=True)
        )

    async def aresume(
        self,
        ref: InvocationRef,
        wait_id: str,
        response: object,
    ) -> InvocationResult:
        return await self._await(
            self._submit(
                self._resume(ref, wait_id, response, wait_for_boundary=True)
            )
        )

    def submit_resume(
        self,
        ref: InvocationRef,
        wait_id: str,
        response: object,
    ) -> InvocationSubmission:
        return self._run(
            self._resume(ref, wait_id, response, wait_for_boundary=False)
        )

    async def asubmit_resume(
        self,
        ref: InvocationRef,
        wait_id: str,
        response: object,
    ) -> InvocationSubmission:
        return await self._await(
            self._submit(
                self._resume(ref, wait_id, response, wait_for_boundary=False)
            )
        )

    def cancel(
        self,
        ref: InvocationRef,
        reason: str | None = None,
    ) -> InvocationResult:
        return self._run(self._cancel(ref, reason))

    async def acancel(
        self,
        ref: InvocationRef,
        reason: str | None = None,
    ) -> InvocationResult:
        return await self._await(self._submit(self._cancel(ref, reason)))

    def signal(self, ref: InvocationRef, endpoint: str, payload: object, *, source_id: str, sequence: int, target: RuntimeHandle | None = None) -> SignalReceipt:
        """Deliver within the controlled Root graph; external Waits do not wake."""
        self._control_ref(ref)
        request = SendSignalRequest(handle=target or RuntimeHandle(**ref.model_dump()), endpoint=endpoint, payload=payload)
        return self._run(self._signal(ref, request, source_id, sequence))

    async def asignal(self, ref: InvocationRef, endpoint: str, payload: object, *, source_id: str, sequence: int, target: RuntimeHandle | None = None) -> SignalReceipt:
        self._control_ref(ref)
        request = SendSignalRequest(handle=target or RuntimeHandle(**ref.model_dump()), endpoint=endpoint, payload=payload)
        return await self._await(self._submit(self._signal(ref, request, source_id, sequence)))

    def recover(
        self, ref: InvocationRef, *, source: RecoverySource | None = None,
        request_id: str | None = None, expected_version: int | None = None
    ) -> InvocationResult:
        """Continue the same graph; terminal reopening requires caller-owned canonical history.

        Paused and interrupted graphs use their durable workspace directly.
        expected_version compares the Root Session sequence before admission.
        """
        return self._run(self._recover(ref, source=source, request_id=request_id, expected_version=expected_version))

    async def arecover(
        self, ref: InvocationRef, *, source: RecoverySource | None = None,
        request_id: str | None = None, expected_version: int | None = None
    ) -> InvocationResult:
        future = self._submit(self._recover(ref, source=source, request_id=request_id, expected_version=expected_version))
        source = None
        return await self._await(future)

    # ------------------------------------------------------------------
    # Checkpoints and Child relationships

    def prepare_fork(self, checkpoint, *, source=None, session_id=None):
        """Validate and prepare a new Root graph without executing or installing it."""
        return self._run(self._prepare_fork_checkpoint(checkpoint, source, session_id))

    async def aprepare_fork(self, checkpoint, *, source=None, session_id=None):
        return await self._await(self._submit(self._prepare_fork_checkpoint(checkpoint, source, session_id)))

    async def _prepare_fork_checkpoint(self, checkpoint, source, session_id):
        from ..runtime.fork import prepare_fork
        return prepare_fork(checkpoint, self._workflows, source=source,
            now=self._clock_us(), session_id=session_id)

    def fork(self, checkpoint, *, source=None, session_id=None):
        """Fork a historical Root graph and continue it under new execution identities."""
        return self._run(self._fork_checkpoint(checkpoint, source, session_id))

    async def afork(self, checkpoint, *, source=None, session_id=None):
        return await self._await(self._submit(self._fork_checkpoint(checkpoint, source, session_id)))

    async def _fork_checkpoint(self, checkpoint, source, session_id):
        plan = await self._prepare_fork_checkpoint(checkpoint, source, session_id)
        # Canonical initialization is acknowledged before installing or running
        # the branch; a rejected Sink cannot start an external computation.
        if any(self._repository.state(s.session_id).session is not None for s in plan.graph.sessions):
            raise RuntimeTransitionError('FORK_SESSION_EXISTS', 'Fork requires fresh Session identities.')
        for event in plan.events:
            sink = self._repository.sink
            if sink is not None:
                await sink.append_runtime_event(event)
        loaded = await self._load_checkpoint(plan.graph)
        return await self._recover(loaded.invocations[0])

    def load_checkpoint(
        self, checkpoint: RuntimeGraphCheckpoint | AppCheckpoint
    ) -> CheckpointLoadResult:
        return self._run(self._load_checkpoint(checkpoint))

    async def aload_checkpoint(
        self, checkpoint: RuntimeGraphCheckpoint | AppCheckpoint
    ) -> CheckpointLoadResult:
        return await self._await(self._submit(self._load_checkpoint(checkpoint)))

    def resident_invocations(self) -> tuple[InvocationRef, ...]:
        """Return a stable snapshot of Invocations currently resident in Core."""

        return self._run(self._resident_invocations())

    async def aresident_invocations(self) -> tuple[InvocationRef, ...]:
        """Asynchronously return Invocations currently resident in Core."""

        return await self._await(self._submit(self._resident_invocations()))

    def unload_session(
        self, ref: InvocationRef, *, capture_checkpoint: bool = False, expected_version: tuple | None = None
    ) -> RuntimeGraphCheckpoint | None:
        """Release a quiescent Root graph, optionally returning its checkpoint."""

        return self._run(self._unload_session(ref, capture_checkpoint=capture_checkpoint, expected_version=expected_version))

    async def aunload_session(
        self, ref: InvocationRef, *, capture_checkpoint: bool = False, expected_version: tuple | None = None
    ) -> RuntimeGraphCheckpoint | None:
        """Asynchronously release a Root graph, optionally returning its checkpoint."""

        return await self._await(self._submit(
            self._unload_session(ref, capture_checkpoint=capture_checkpoint, expected_version=expected_version)))

    # ------------------------------------------------------------------
    # Lifecycle

    def close(
        self, timeout: float | None = 30.0, *, capture_checkpoint: bool = False
    ) -> AppCheckpoint | None:
        """Close once; the first caller selects optional checkpoint capture.

        Concurrent and repeated callers receive the same result, including None.
        Capture cannot be enabled retroactively after a default close.
        """
        _close_timeout(timeout)
        # A timeout detaches this caller; it never cancels the shared close
        # operation after quiescence may already have changed transient state.
        return self._begin_close(capture_checkpoint=capture_checkpoint).result(timeout=timeout)

    async def aclose(
        self, timeout: float | None = 30.0, *, capture_checkpoint: bool = False
    ) -> AppCheckpoint | None:
        """Asynchronous close with the same first-caller capture policy as close."""
        _close_timeout(timeout)
        # Closing belongs to the App, not to any one caller.  Shielding the
        # cross-thread waiter lets a cancelled caller detach without aborting
        # the one shared close operation used by every concurrent caller.
        waiter = asyncio.shield(
            self._runtime_loop.wait(self._begin_close(capture_checkpoint=capture_checkpoint))
        )
        return (
            await waiter
            if timeout is None
            else await asyncio.wait_for(waiter, timeout)
        )

    def _begin_close(self, *, capture_checkpoint: bool = False) -> Future[AppCheckpoint | None]:
        """Start exactly one process-local close operation and share its result."""

        with self._close_lock:
            if self._closed:
                completed: Future[AppCheckpoint | None] = Future()
                completed.set_result(self._closed_checkpoint)
                return completed
            if self._close_future is not None:
                return self._close_future
            future: Future[AppCheckpoint | None] = Future()
            self._close_future = future
            self._closing = True
            threading.Thread(
                target=self._complete_close,
                args=(future, capture_checkpoint),
                name="autoagent-close",
                daemon=True,
            ).start()
            return future

    def _complete_close(
        self,
        future: Future[AppCheckpoint | None],
        capture_checkpoint: bool,
    ) -> None:
        """Coordinate Runtime-loop quiescence outside every caller loop."""

        try:
            # Quiesce and settle even a preloaded repository; capture is optional.
            checkpoint = self._runtime_loop.run(
                self._close(capture_checkpoint=capture_checkpoint))
            self._runtime_loop.close()
            if self._owns_node_executor:
                self._node_executor.close()
        except BaseException as error:
            with self._close_lock:
                self._closing = False
                if self._close_future is future:
                    self._close_future = None
            future.set_exception(error)
            return
        with self._close_lock:
            self._closed = True
            self._closing = False
            self._closed_checkpoint = checkpoint
        if self._runtime_resource_error is not None:
            future.set_exception(self._runtime_resource_error)
        else:
            future.set_result(checkpoint)

    # ------------------------------------------------------------------
    # Runtime operations


    async def _invoke(
        self,
        workflow: Workflow | str,
        value: object,
        *,
        session_id: str | None,
        session_context: dict[str, object] | None,
        entry_node_id: str | None,
        wait_for_boundary: bool,
        before_start: Callable[[InvocationRef], Awaitable[None]] | None = None,
    ) -> InvocationResult | InvocationSubmission:
        compiled = self._resolve_workflow(workflow)
        session_id = session_id or str(uuid4())
        if session_id in self._recovering:
            raise RuntimeTransitionError('INVOCATION_STILL_LIVE', 'Graph recovery is in progress.')
        if self._parent_plan(session_id) is not None:
            raise RuntimeTransitionError(
                "SESSION_OWNED_BY_CHILD",
                "A Child Session cannot be replaced through root invocation admission.",
            )
        entry = entry_node_id or _single_entry(compiled)
        if entry not in compiled.entry_node_ids:
            raise RuntimeTransitionError(
                "INVOCATION_ENTRY_INVALID",
                f"Node {entry!r} is not an Entry of Workflow {compiled.workflow_id!r}.",
            )
        entry_node = compiled.node(entry)
        if entry_node.input_mapping is None and entry_node.input_contract is not None:
            # Public values are strict Python-domain objects.  Runtime State
            # owns only their canonical durable representation; execution
            # restores the domain value before calling the Operator.
            value = entry_node.input_contract.to_record(value)
        # Preserve prompt admission rejection while an old Child is awaiting ACK.
        initial = self._repository.state(session_id)
        if initial.session is not None and session_context is not None:
            raise RuntimeTransitionError(
                "SESSION_CONTEXT_ALREADY_OPEN",
                "session_context can only be provided when opening a new Session.")
        current = initial.invocation
        if current is not None and not current.terminal:
            raise RuntimeTransitionError(
                "SESSION_INVOCATION_ACTIVE", "Session already has an active Invocation.")
        if current is not None and current.terminal and any(
            self._task_runtime.is_live(child_id)
            for child_id in self._descendant_sessions(session_id)
        ):
            raise RuntimeTransitionError(
                "SESSION_CHILDREN_ACTIVE",
                "A Session cannot replace its Invocation while Children are settling.",
            )
        if self._result_leases.get(session_id, 0):
            raise RuntimeTransitionError(
                "SESSION_RESULT_PENDING", "Session still owns an undelivered result.")
        invocation_id: str | None = None
        leased = False
        try:
            async with self._graph_gate(session_id):
                if session_id in self._recovering:
                    raise RuntimeTransitionError(
                        "INVOCATION_STILL_LIVE", "Graph recovery is in progress.")
                state = self._repository.state(session_id)
                old_child_sessions: tuple[str, ...] = ()
                retired_invocation_ids: tuple[str, ...] = ()
                if state.session is None:
                    pass
                elif session_context is not None:
                    raise RuntimeTransitionError(
                        "SESSION_CONTEXT_ALREADY_OPEN",
                        "session_context can only be provided when opening a new Session.",
                    )
                elif state.invocation is not None and not state.invocation.terminal:
                    raise RuntimeTransitionError(
                        "SESSION_INVOCATION_ACTIVE",
                        "Session already has an active Invocation.",
                    )
                elif state.invocation is not None:
                    old_child_sessions = self._descendant_sessions(session_id)
                    for child_id in old_child_sessions:
                        if not self._task_runtime.is_live(child_id):
                            await self._settle_runtime_commits((child_id,))
                    active_children = [
                        child_id
                        for child_id in old_child_sessions
                        if (
                            (child := self._repository.state(child_id).invocation) is None
                            or not child.terminal
                            or self._task_runtime.is_live(child_id)
                        )
                    ]
                    if active_children:
                        raise RuntimeTransitionError(
                            "SESSION_CHILDREN_ACTIVE",
                            "A Session cannot replace its Invocation while spawned "
                            "Children are active or still settling.",
                        )
                    retired_invocation_ids = (
                        state.invocation.id,
                        *(
                            child.id
                            for child_session_id in old_child_sessions
                            if (
                                child := self._repository.state(child_session_id).invocation
                            ) is not None
                        ),
                    )

                if self._result_leases.get(session_id, 0):
                    raise RuntimeTransitionError(
                        "SESSION_RESULT_PENDING",
                        "Session cannot replace its Invocation before the current "
                        "public result boundary has been delivered.",
                    )
                self._acquire_result_lease(session_id)
                leased = True

                if state.invocation is not None:
                    # A terminal graph may still own captured Child Events whose
                    # Host append failed after the public parent boundary (notably
                    # for spawned Children).  Confirm every old Event before root
                    # replacement; otherwise retiring Child State would silently
                    # drain the only recoverable copy of unacknowledged progress.
                    previous_graph = (session_id, *old_child_sessions)
                    await self._settle_runtime_commits(previous_graph)
                    # A Child task whose terminal Event export failed is no longer
                    # live, but its parent phase can still be ``accepted``.  Once
                    # the retry above makes every terminal Child durable, converge
                    # those orphaned settle tails from leaves to Root.  Live tasks
                    # were rejected before this point so this cannot race their own
                    # ``_settle_child`` calls.
                    for child_session_id in reversed(old_child_sessions):
                        child = self._repository.state(child_session_id).invocation
                        if child is not None and child.terminal:
                            await self._settle_child(child_session_id, child.id)
                    if not self._child_graph_settled(
                        session_id,
                        old_child_sessions,
                    ):
                        raise RuntimeTransitionError(
                            "SESSION_CHILDREN_ACTIVE",
                            "A Session cannot replace its Invocation before every "
                            "Child plan reaches its terminal phase.",
                        )
                invocation_id = str(uuid4())
                ref = InvocationRef(
                    session_id=session_id,
                    invocation_id=invocation_id,
                    workflow_id=compiled.workflow_id,
                    workflow_revision_id=compiled.workflow_revision_id,
                )
                if before_start is not None:
                    await before_start(ref)
                if state.session is None:
                    await self._emit(session_id, None, SessionOpened(session_context or {}))
                if retired_invocation_ids:
                    self._admission_retirements[session_id] = (
                        invocation_id, old_child_sessions, retired_invocation_ids)
                try:
                    await self._emit(
                        session_id,
                        invocation_id,
                        InvocationStarted(
                            compiled.workflow_id,
                            compiled.workflow_revision_id,
                            entry,
                            value,
                        ),
                    )
                finally:
                    current = self._repository.state(session_id).invocation
                    if current is not None and current.id == invocation_id:
                        self._finish_admission_retirement(session_id)
                self._start_drive(compiled, session_id, invocation_id, None, None)
            if not wait_for_boundary:
                return InvocationSubmission(ref)
            await self._await_graph_boundary(ref)
            return await self._result(ref)
        except asyncio.CancelledError:
            current = self._repository.state(session_id).invocation
            if (
                not self._public_caller_is_cancelling()
                and invocation_id is not None
                and current is not None
                and current.id == invocation_id
                and current.terminal
            ):
                # A control operation first commits the terminal State and
                # then cancels the physical drive.  Cancellation of the
                # awaited drive is not cancellation of this public caller;
                # return the stable terminal boundary.
                return await self._result(
                    InvocationRef(
                        session_id=session_id,
                        invocation_id=invocation_id,
                        workflow_id=current.workflow_id,
                        workflow_revision_id=current.workflow_revision_id,
                    )
                )
            if not self._closing:
                if (
                    invocation_id is not None
                    and current is not None
                    and current.id == invocation_id
                    and not current.terminal
                ):
                    await self._cancel_graph(
                        InvocationRef(
                            session_id=session_id,
                            invocation_id=invocation_id,
                            workflow_id=current.workflow_id,
                            workflow_revision_id=current.workflow_revision_id,
                        ),
                        "Invocation caller cancelled.",
                    )
                elif current is None:
                    await self._discard_incomplete_session(session_id)
            raise
        except BaseException:
            raise
        finally:
            if leased:
                self._release_result_lease(session_id)

    async def _resume(
        self,
        ref: InvocationRef,
        wait_id: str,
        response: object,
        *,
        wait_for_boundary: bool,
    ) -> InvocationResult | InvocationSubmission:
        ref = self._control_ref(ref)
        state = self._state_for_ref(ref, active=True)
        if state.invocation.stopping:
            raise RuntimeTransitionError("INVOCATION_STOPPING", "Cannot resume a stopping graph.")
        root = self._root_session_id(ref.session_id)
        self._acquire_result_lease(root)
        try:
            matches = [(sid, self._repository.state(sid)) for sid in (root, *self._descendant_sessions(root))
                       if (inv := self._repository.state(sid).invocation) is not None
                       and wait_id in inv.scheduler.waits and inv.scheduler.waits[wait_id].status == "waiting"]
            if len(matches) != 1:
                raise RuntimeTransitionError("WAIT_NOT_WAITING", "Wait must identify exactly one active graph Wait.")
            target, state = matches[0]
            if root in self._recovering and target not in self._recovering[root]:
                raise RuntimeTransitionError("INVOCATION_STILL_LIVE", "Child recovery admission is in progress.")
            invocation = state.invocation
            assert invocation is not None
            wait_state = invocation.scheduler.waits.get(wait_id)
            if wait_state is None or wait_state.status != "waiting":
                raise RuntimeTransitionError(
                    "WAIT_NOT_WAITING", f"Wait {wait_id!r} is not waiting."
                )
            workflow = self._workflow_for_state(state)
            occurrence = invocation.scheduler.occurrences[wait_state.occurrence_id]
            node = workflow.node(occurrence.node_id)
            if not isinstance(node.executable, Wait):
                raise RuntimeTransitionError(
                    "WAIT_NODE_INVALID", "Wait belongs to a non-Wait Node."
                )
            validated = node.executable.output_contract.to_record(response)
            await self._emit(
                target, invocation.id, WaitResumed(wait_id, validated)
            )
            if not self._graph_is_paused(target):
                task = self._task_runtime.task(target)
                if task is None:
                    self._start_drive(workflow, target, invocation.id, None, None)
                else:
                    self._task_runtime.wake(target)
            if not wait_for_boundary:
                return InvocationSubmission(ref)
            await self._await_graph_boundary(ref)
            return await self._result(ref)
        except asyncio.CancelledError:
            if self._drive_cancelled_at_terminal_boundary(ref):
                return await self._result(ref)
            if not self._closing:
                await self._finish_caller_cancellation(ref)
            raise
        finally:
            self._release_result_lease(root)

    async def _status(self, ref: InvocationRef) -> InvocationResult:
        ref = self._control_ref(ref)
        self._state_for_ref(ref)
        root = self._root_session_id(ref.session_id)
        self._acquire_result_lease(root)
        try:
            return await self._result(ref, flush_user_events=False)
        finally:
            self._release_result_lease(root)

    def _remaining_children(self, session_id: str) -> int:
        invocation = self._repository.state(session_id).invocation
        if invocation is None or isinstance(invocation, ChildResult):
            return 0
        return self._repository.execution_index(session_id).children_remaining

    def _runtime_identity(self, session_id):
        inv = self._repository.state(session_id).invocation
        handle = RuntimeHandle(session_id=session_id, invocation_id=inv.id,
            workflow_id=inv.workflow_id, workflow_revision_id=inv.workflow_revision_id)
        owner = self._parent_plan(session_id, inv.id)
        if owner is None:
            return handle, None
        parent = self._repository.state(owner[0]).invocation
        return handle, RuntimeHandle(session_id=owner[0], invocation_id=parent.id,
            workflow_id=parent.workflow_id, workflow_revision_id=parent.workflow_revision_id)

    async def _resume_runtime(self, caller_session_id, caller_invocation_id, call_id, request):
        """Consume one exact Wait, acknowledging its effect before starting execution."""
        request = ResumeRequest.model_validate(request)
        target = request.handle.session_id
        root = self._root_session_id(caller_session_id)
        async with self._graph_gate(root).shared(), self._session_transition_lock(target):
            caller = self._repository.state(caller_session_id).invocation
            call = runtime_call(caller, call_id) if caller is not None else None
            if (caller is None or caller.id != caller_invocation_id or call is None
                    or call.operator_id != 'system_command:resume' or call.status != 'running'
                    or thaw(call.input) != request.model_dump(mode='python')):
                raise RuntimeTransitionError('RESUME_CALL_MISMATCH', 'Resume requires its active recorded Command Call.')
            state = self._repository.state(target)
            inv = state.invocation
            if (inv is None or self._root_session_id(target) != root
                    or self._runtime_identity(target)[0] != request.handle):
                raise RuntimeTransitionError('RUNTIME_HANDLE_MISMATCH', 'Resume requires an exact Handle in the caller graph.')
            await self._settle_runtime_commits((target,))
            state = self._repository.state(target)
            inv = state.invocation
            origin = {'session_id': caller_session_id, 'invocation_id': caller_invocation_id,
                      'call_id': call_id, 'response_digest': child_input_digest(request.response)}
            existing = inv.resume_receipts.get(call_id)
            if existing is not None:
                if dict(existing) != {**origin, 'wait_id': request.wait_id}:
                    raise RuntimeTransitionError('RESUME_CALL_MISMATCH', 'Resume Call was reused with another request.')
            else:
                self._check_command_deadline(caller_session_id, call_id)
                if self._branch_stopping(caller_session_id) or self._branch_stopping(target) or inv.terminal:
                    raise RuntimeTransitionError('INVOCATION_STOPPING', 'Resume target or caller is stopping or terminal.')
                wait = inv.scheduler.waits.get(request.wait_id)
                if wait is None or wait.status != 'waiting':
                    raise RuntimeTransitionError('WAIT_NOT_WAITING', 'Wait does not belong to the target or was already consumed.')
                workflow = self._workflow_for_state(state)
                node = workflow.node(inv.scheduler.occurrences[wait.occurrence_id].node_id)
                if not isinstance(node.executable, Wait):
                    raise RuntimeTransitionError('WAIT_NODE_INVALID', 'Resume requires a Wait Node.')
                response = node.executable.output_contract.to_record(request.response)
                await self._emit_locked(target, inv.id, WaitResumed(request.wait_id, response, origin))
            # A replay can find an already completed/compacted target. Only still
            # runnable targets need a wake; this never joins the target or Root.
            inv = self._repository.state(target).invocation
            if not inv.terminal and not self._branch_stopping(target) and inv.status != 'settling' and not self._graph_is_paused(target):
                if self._task_runtime.task(target) is None:
                    self._start_drive(self._workflow_for_state(self._repository.state(target)), target, inv.id, None, None)
                else:
                    self._task_runtime.wake(target)
            return ResumeReceipt(handle=request.handle, wait_id=request.wait_id)

    async def _release_resume(self, caller_session_id, caller_invocation_id, call_id, target):
        """Retire the target proof only after the caller's result is acknowledged."""
        root = self._root_session_id(caller_session_id)
        async with self._graph_gate(root).shared(), self._session_transition_lock(target):
            await self._settle_runtime_commits((target,))
            caller_state = self._repository.state(caller_session_id)
            caller = caller_state.invocation
            inv = self._repository.state(target).invocation
            if inv is None or call_id not in inv.resume_receipts:
                return
            receipt = inv.resume_receipts[call_id]
            call = runtime_call(caller, call_id) if caller is not None else None
            if (caller is None or caller.id != caller_invocation_id
                    or receipt['session_id'] != caller_session_id or receipt['invocation_id'] != caller_invocation_id
                    or not (caller.terminal or (call is not None and (call.status in {'completed', 'cancelled'}
                        or call.status == 'failed' and call.retry_at_us is None)))):
                raise RuntimeTransitionError('RESUME_RECEIPT_ACTIVE', 'Resume Call has not settled.')
            await self._emit_locked(target, inv.id, ResumeReceiptReleased(call_id, caller_state.sequence))

    async def _collect_resume_receipts(self, root):
        """Retire proofs abandoned by cancellation, without scanning ordinary graphs."""
        for target in tuple(self._resume_receipt_targets):
            if self._root_session_id(target) != root:
                continue
            inv = self._repository.state(target).invocation
            for call_id, receipt in tuple(inv.resume_receipts.items()):
                caller = self._repository.state(receipt['session_id']).invocation
                call = runtime_call(caller, call_id) if caller is not None else None
                if caller is not None and (caller.terminal or (call is not None and (call.status in {'completed', 'cancelled'}
                        or call.status == 'failed' and call.retry_at_us is None))):
                    await self._release_resume(receipt['session_id'], receipt['invocation_id'], call_id, target)

        await self._collect_signal_receipts(root)

    async def _cancel_runtime(self, caller_session_id, caller_invocation_id, call_id, request):
        request = CancelRequest.model_validate(request)
        target = request.handle.session_id
        root = self._root_session_id(caller_session_id)
        async with self._graph_gate(root).shared(), self._session_transition_lock(target):
            caller = self._repository.state(caller_session_id).invocation
            call = runtime_call(caller, call_id) if caller else None
            inv = self._repository.state(target).invocation
            if (caller is None or caller.id != caller_invocation_id or call is None
                    or call.status != 'running' or call.operator_id != 'system_command:cancel'
                    or thaw(call.input) != request.model_dump(mode='python')):
                raise RuntimeTransitionError('CANCEL_CALL_MISMATCH', 'Cancel requires its active recorded Call.')
            if (inv is None or self._root_session_id(target) != root
                    or self._runtime_identity(target)[0] != request.handle):
                raise RuntimeTransitionError('RUNTIME_HANDLE_MISMATCH', 'Cancel requires an exact Handle in the caller graph.')
            await self._settle_runtime_commits((target,))
            inv = self._repository.state(target).invocation
            origin = {'session_id': caller_session_id, 'invocation_id': caller_invocation_id,
                      'call_id': call_id, 'reason_digest': child_input_digest(request.reason)}
            if inv.cancel_origin == origin:
                disposition = 'requested'
            elif inv.terminal:
                disposition = 'already_terminal'
            elif self._branch_stopping(target):
                disposition = 'already_stopping'
            else:
                self._check_command_deadline(caller_session_id, call_id)
                await self._emit_locked(target, inv.id, CancellationRequested(request.reason, origin))
                disposition = 'requested'
            inv = self._repository.state(target).invocation
            if not inv.terminal and inv.stopping:
                self._schedule_command_cancellation(root, target, inv)
            if self._branch_stopping(caller_session_id):
                # The caller is part of the cancelled subtree. Its Call may
                # already be cancelled by the durable stop intent.
                raise asyncio.CancelledError()
            return CancelReceipt(handle=request.handle, disposition=disposition)

    def _schedule_command_cancellation(self, root, target, invocation):
        if target in self._command_cancel_tasks:
            return
        self._graph_controls[root] = self._graph_controls.get(root, 0) + 1
        ref = self._ref_for_invocation(target, invocation)
        async def finish():
            try:
                await self._cancel_graph_operation(ref, invocation.cancel_reason)
            except Exception as error:
                self._drive_errors[root] = error
            finally:
                self._graph_controls[root] -= 1
                if not self._graph_controls[root]:
                    self._graph_controls.pop(root)
                self._command_cancel_tasks.pop(target, None)
                self._notify_boundary(root)
        self._command_cancel_tasks[target] = asyncio.create_task(finish())

    async def _status_runtime(self, caller_session_id, handle):
        """Read one same-graph snapshot without driving or settling the target.

        No suspension occurs between validation and projection: all repository
        publication runs on the Runtime loop and follows Sink acknowledgement.
        """
        handle = RuntimeHandle.model_validate(handle)
        inv = self._repository.state(handle.session_id).invocation
        caller = self._repository.state(caller_session_id).invocation
        if caller is not None and inv is None:
            owner = self._parent_plan(handle.session_id, handle.invocation_id)
            if owner is not None and self._root_session_id(caller_session_id) == self._root_session_id(handle.session_id):
                parent = self._repository.state(owner[0]).invocation
                plan = parent.child_plans[owner[1]]
                if (plan.workflow_id, plan.workflow_revision_id) == (handle.workflow_id, handle.workflow_revision_id):
                    status = "cancelled" if plan.units[owner[2]].phase == "abandoned" else "created"
                    return RuntimeObservation(handle=handle, status=status,
                        version=child_input_digest({"handle": handle.model_dump(), "status": status}))
        if (caller is None or inv is None
                or self._root_session_id(caller_session_id) != self._root_session_id(handle.session_id)
                or self._runtime_identity(handle.session_id)[0] != handle):
            raise RuntimeTransitionError('RUNTIME_HANDLE_MISMATCH', 'Status requires an exact Handle in the caller graph.')
        sessions = (handle.session_id, *self._descendant_sessions(handle.session_id))
        return self._runtime_observation(handle, sessions)

    def _check_command_deadline(self, sid, call_id):
        """Reject a new effect after expiry; accepted receipt lookup runs first."""
        inv = self._repository.state(sid).invocation
        call = runtime_call(inv, call_id)
        if call.deadline_at_us is not None and self._clock_us() >= call.deadline_at_us:
            from ..errors import NodeTimeoutError
            node = self._workflow_for_state(self._repository.state(sid)).node(inv.scheduler.occurrences[call.occurrence_id].node_id)
            raise NodeTimeoutError(node.id, node.timeout.seconds)

    def _runtime_observation(self, handle, sessions):
        inv = self._repository.state(handle.session_id).invocation
        waits = self._runtime_waits(sessions)
        return RuntimeObservation(handle=handle, status=inv.status, pending_outcome=inv.pending_outcome,
            output=thaw(inv.output), error=asdict(inv.error) if inv.error else None,
            cancel_reason=inv.cancel_reason, waits=waits, version=self._observation_version(handle, inv, waits))

    def _runtime_waits(self, sessions):
        return [RuntimeWait(handle=self._runtime_identity(sid)[0], wait_id=w.id,
            request=thaw(w.request) if w.kind == "external" else None, kind=w.kind,
            condition=thaw(w.request) if w.kind != "external" else None)
            for sid in sessions if (inv := self._repository.state(sid).invocation) is not None
            for w in inv.scheduler.waits.values()
            if w.status == 'waiting' and not self._branch_stopping(sid)]

    def _notify_boundary(self, root: str) -> None:
        self._boundary_revisions[root]=self._boundary_revisions.get(root,0)+1
        self._schedule_waits(root)
        event = self._boundary_events.get(root)
        if event is not None:
            event.set()

    def _branch_stopping(self, session_id: str) -> bool:
        while True:
            inv = self._repository.state(session_id).invocation
            if inv is not None and inv.stopping:
                return True
            parent = self._parent_plan(session_id, inv.id if inv is not None else None)
            if parent is None:
                return False
            session_id = parent[0]

    def _graph_waits(self, root: str) -> tuple[InvocationWait, ...]:
        return tuple(InvocationWait(w.id, thaw(w.request) if w.kind == "external" else None, w.kind, thaw(w.request) if w.kind != "external" else None)
                     for sid in (root, *self._descendant_sessions(root))
                     if (inv := self._repository.state(sid).invocation) is not None
                     for w in inv.scheduler.waits.values() if w.status == 'waiting' and not self._branch_stopping(sid))

    def _graph_boundary_state(self, ref: InvocationRef) -> tuple[bool, bool, bool]:
        """One rule shared by Core joining and payload-free Host observation."""
        root = ref.session_id
        current = self._state_for_ref(ref).invocation
        sessions = (root, *self._descendant_sessions(root))
        for sid in sessions:
            error = self._drive_errors.get(sid)
            if error is not None:
                raise error
        live = any(self._task_runtime.is_live(sid) for sid in sessions)
        controls = bool(self._graph_controls.get(root))
        pending_wake = any(w.status == 'waiting' and w.kind != 'external'
            and self._ready_condition(sid, w.kind, w.request) is not None
            for sid in sessions if (inv := self._repository.state(sid).invocation) is not None
            and not inv.stopping for w in inv.scheduler.waits.values())
        # A child drive may be publishing its final Wait/settle tail. Do not
        # expose a transient boundary before an owning Await can observe it.
        pending_wake |= any(self._task_runtime.is_live(sid)
            and (inv := self._repository.state(sid).invocation) is not None
            and inv.status in {'waiting', 'settling'}
            and not self._repository.execution_index(sid).running
            for sid in sessions)
        settled = current.terminal and not live and not controls and self._child_graph_settled(root,sessions[1:])
        boundary = settled or current.control_state=='paused' and not live and not controls
        boundary |= not pending_wake and not current.terminal and not current.stopping and root not in self._wait_pumps and not controls and not self._task_runtime.is_live(root) and any(
            (inv := self._repository.state(sid).invocation) is not None
            and any(w.status=='waiting' and inv.scheduler.occurrences[w.occurrence_id].status == 'waiting'
                    and (not live or w.kind not in {'child','any'} or w.kind=='any' and any(c['kind']!='child' for c in w.request['cases']))
                    for w in inv.scheduler.waits.values()) and not self._branch_stopping(sid) for sid in sessions)
        interrupted = not boundary and not pending_wake and not live and root not in self._wait_pumps and not controls
        return bool(boundary), bool(settled), bool(interrupted)

    async def _await_graph_boundary(self, ref: InvocationRef) -> None:
        """Wait without polling; external Child Waits remain resumable through Root."""
        root = ref.session_id
        event = self._boundary_events[root]
        while True:
            event.clear()
            boundary, _, interrupted = self._graph_boundary_state(ref)
            if boundary:
                return
            if interrupted:
                raise RuntimeTransitionError("INVOCATION_NOT_LIVE", "Graph needs recover() before it can reach a boundary.")
            await event.wait()

    async def _join(
        self,
        ref: InvocationRef,
        timeout: float | None,
    ) -> InvocationResult:
        ref = self._control_ref(ref)
        self._state_for_ref(ref)
        root = self._root_session_id(ref.session_id)
        self._acquire_result_lease(root)
        try:
            try:
                await asyncio.wait_for(self._await_graph_boundary(ref), timeout)
            except TimeoutError as error:
                raise TimeoutError("Invocation did not reach a stable boundary in time.") from error
            return await self._result(ref)
        finally:
            self._release_result_lease(root)

    async def _cancel(
        self,
        ref: InvocationRef,
        reason: str | None,
    ) -> InvocationResult:
        ref = self._control_ref(ref)
        self._state_for_ref(ref, active=True)
        root = self._root_session_id(ref.session_id)
        self._acquire_result_lease(root)
        try:
            operation = asyncio.create_task(self._cancel_graph(ref, reason))
            try:
                await asyncio.shield(operation)
            except asyncio.CancelledError:
                await asyncio.shield(operation)
                raise
            return await self._result(ref)
        finally:
            self._release_result_lease(root)

    async def _cancel_graph(self, ref: InvocationRef, reason: str | None) -> None:
        root = self._root_session_id(ref.session_id)
        self._graph_controls[root] = self._graph_controls.get(root, 0) + 1
        try:
            await self._cancel_graph_operation(ref, reason)
        finally:
            self._graph_controls[root] -= 1
            if not self._graph_controls[root]:
                self._graph_controls.pop(root)
            self._notify_boundary(root)

    async def _cancel_graph_operation(self, ref: InvocationRef, reason: str | None) -> None:
        root = self._root_session_id(ref.session_id)
        async with self._graph_gate(root):
            target = ref.session_id
            session_ids = (target, *self._descendant_sessions(target))
            await self._settle_runtime_commits(session_ids)
            root_state = self._repository.state(target)
            root_invocation = root_state.invocation
            if root_invocation is None or self._ref_for_invocation(target, root_invocation) != ref:
                raise RuntimeTransitionError('INVOCATION_REF_STALE', 'Cancellation target changed.')
            if root_invocation is not None and not root_invocation.terminal:
                await self._emit(
                    target, root_invocation.id, InvocationCancelled(reason)
                )
            for session_id in session_ids[1:]:
                invocation = self._repository.state(session_id).invocation
                if invocation is not None and not invocation.terminal:
                    await self._emit(
                        session_id,
                        invocation.id,
                        InvocationCancelled(reason or "Parent Invocation cancelled."),
                    )
            tasks = [
                self._task_runtime.task(session_id) for session_id in session_ids
            ]
            for sid, task in zip(session_ids, tasks):
                inv = self._repository.state(sid).invocation
                if task is not None and not task.cancelling() and inv.pending_outcome != "failed":
                    task.cancel()
        if any(task is not None for task in tasks):
            await asyncio.gather(
                *(task for task in tasks if task is not None),
                return_exceptions=True,
            )
        for session_id in reversed(session_ids):
            await self._settle_unopened_children(session_id)
            await self._finish_settling(session_id)
            invocation = self._repository.state(session_id).invocation
            if invocation is not None and invocation.terminal:
                await self._settle_child(session_id, invocation.id)
        target_invocation = self._repository.state(target).invocation
        if target_invocation is not None and target_invocation.terminal:
            await self._settle_child(target, target_invocation.id)
        await self._collect_resume_receipts(self._root_session_id(target))
        for session_id in session_ids:
            self._drive_errors.pop(session_id, None)

    async def _recover(self, ref, *, source=None, request_id=None, expected_version=None):
        ref = self._control_ref(ref)
        inv = self._state_for_ref(ref).invocation
        root = self._root_session_id(ref.session_id)
        if inv.control_state == "pausing" and root in self._pause_operations:
            raise RuntimeTransitionError("GRAPH_PAUSING", "Pause must finish before recovery.")
        accepted = self._repository.state(root).invocation
        if request_id and accepted.last_recovery_id == request_id and (
                accepted.status != 'running' or accepted.control_state != 'active' or not self._recovery_not_dispatched(root, request_id) or any(
                    self._task_runtime.is_live(sid) for sid in (root, *self._descendant_sessions(root)))):
            return await self._status(ref)
        gate = self._graph_gates.get(root)
        if root in self._recovering or (gate is not None and not gate.idle):
            raise RuntimeTransitionError(
                "INVOCATION_STILL_LIVE", "Graph admission or recovery is in progress.")
        self._recovering[root] = set()
        try:
            operation = self._recover_reserved(ref, source=source, request_id=request_id, expected_version=expected_version)
            source = None
            return await operation
        finally:
            self._recovering.pop(root, None)

    async def _recover_reserved(
        self, ref: InvocationRef, *, source: RecoverySource | None = None,
        request_id: str | None = None, expected_version: int | None = None
    ) -> InvocationResult:
        ref = self._control_ref(ref)
        self._state_for_ref(ref)
        root = self._root_session_id(ref.session_id)
        target_path = {ref.session_id}
        current_session_id = ref.session_id
        while current_session_id != root:
            current = self._repository.state(current_session_id).invocation
            parent = self._parent_plan(
                current_session_id,
                current.id if current is not None else None,
            )
            if parent is None:
                raise RuntimeTransitionError(
                    "CHILD_HANDLE_UNKNOWN",
                    "Recovery target is not owned by the current Root graph.",
                )
            current_session_id = parent[0]
            target_path.add(current_session_id)
        self._acquire_result_lease(root)
        try:
            if self._graph_controls.get(root) or any(
                self._task_runtime.is_live(session_id)
                for session_id in (root, *self._descendant_sessions(root))
            ):
                raise RuntimeTransitionError(
                    "INVOCATION_STILL_LIVE",
                    "Recovery cannot run while this App owns a graph task.",
                )
            async with self._graph_gate(root):
                await self._settle_runtime_commits((root, *self._descendant_sessions(root)))
                duplicate = await self._prepare_recovery(ref, source, expected_version, request_id)
                source = None
            if duplicate:
                return await self._result(ref)
            clean = self._repository.state(root).invocation.control_state == "paused"
            async with self._graph_gate(root):
                await self._settle_runtime_commits((root, *self._descendant_sessions(root)))
                clean = clean or self._repository.state(root).invocation.control_state == "paused"
            if clean:
                await self._continue_paused_graph(root)
            elif self._repository.state(root).invocation.control_state == "pausing":
                # Interrupted pause is crash recovery, not clean continuation.
                async with self._graph_gate(root):
                    sessions = (root, *self._descendant_sessions(root))
                    await self._settle_runtime_commits(sessions)
                    error = None
                    for sid in sessions:
                        state = self._repository.state(sid)
                        if state.invocation is not None and not state.invocation.terminal:
                            workflow = self._workflow_for_state(state)
                            error = self._recovery_error(workflow, state)
                            if error is not None:
                                break
                    inv = self._repository.state(root).invocation
                    if error is None and not inv.stopping and not inv.terminal:
                        await self._emit(root, inv.id, GraphResumed())
                    elif error is not None:
                        await self._emit(root, inv.id, InvocationFailed(error))
            await self._recover_session(
                root,
                set(),
                wait_for_boundary=False,
                target_path=frozenset(target_path),
                clean=clean,
            )
            await self._await_graph_boundary(ref)
            await self._collect_resume_receipts(root)
            return await self._result(ref)
        except asyncio.CancelledError:
            if self._drive_cancelled_at_terminal_boundary(ref):
                return await self._result(ref)
            if not self._closing:
                await self._finish_caller_cancellation(ref)
            raise
        finally:
            self._release_result_lease(root)

    async def _finish_caller_cancellation(self, ref: InvocationRef) -> None:
        current = self._repository.state(ref.session_id).invocation
        if current is None or current.id != ref.invocation_id or current.terminal:
            return
        operation = asyncio.create_task(
            self._cancel_graph(ref, "Invocation caller cancelled.")
        )
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            await asyncio.shield(operation)
            raise

    async def _recover_session(
        self,
        session_id: str,
        seen: set[str],
        *,
        wait_for_boundary: bool,
        target_path: frozenset[str],
        clean: bool = False,
    ) -> None:
        """Restore one graph branch while preserving spawn detachment."""

        if session_id in seen:
            return
        seen.add(session_id)
        # A result may have reached the Sink while its ACK was lost. Publish
        # that exact pending event before deciding which work needs recovery.
        async with self._graph_gate(self._root_session_id(session_id)).shared(), self._session_transition_lock(session_id):
            await self._settle_runtime_commits((session_id,))
        state = self._repository.state(session_id)
        invocation = state.invocation
        if invocation is None:
            return
        self._drive_errors.pop(session_id, None)
        if isinstance(invocation, ChildResult):
            await self._settle_child(session_id, invocation.id)
            return
        await self._accept_recovered_child_invocations(session_id, invocation.id)
        state = self._repository.state(session_id)
        invocation = state.invocation
        assert invocation is not None
        if invocation.stopping:
            # A persisted stop intent owns no resumable business work.
            # Finish descendant cancellation without replaying Operators.
            await self._cancel_descendants(
                session_id,
                invocation.cancel_reason
                or "Ancestor Invocation did not complete successfully.",
            )
            await self._settle_child(session_id, invocation.id)
            return
        workflow = self._workflow_for_state(state)
        validate_signal_workflow(invocation, workflow)
        for wait in invocation.scheduler.waits.values():
            if wait.status == "waiting" and wait.kind != "external":
                self._validate_wait_target(session_id, wait.kind, wait.request)
        preflight_error = self._workflow_executor.recovery_preflight_error(
            workflow,
            state,
        )
        if not clean and preflight_error is None and invocation.status in {"running", "waiting"} and any(
            item.status in {"running", "waiting"}
            for item in invocation.scheduler.occurrences.values()
        ):
            preflight_error = self._recovery_error(workflow, state)
        if preflight_error is not None:
            # Terminal Scheduler decisions and recovery permission are ancestor
            # preconditions.  Replaying a Child first could create another
            # external side effect after the parent graph was already doomed.
            await self._emit(
                session_id,
                invocation.id,
                InvocationFailed(preflight_error),
            )
            await self._cancel_descendants(
                session_id,
                "Ancestor Invocation cannot continue during crash recovery.",
            )
            await self._settle_child(session_id, invocation.id)
            return
        if not clean and invocation.status == 'running':
            scheduler = invocation.scheduler
            latest = {(call.occurrence_id, call.unit_index): call for call in scheduler.operator_calls.values()
                      if not call.operator_id.startswith('system_command:')
                      and scheduler.occurrences[call.occurrence_id].status == 'running'}
            if any(call.status in ('running', 'lost') for call in latest.values()):
                await self._emit(session_id, invocation.id, RecoveryApplied())
        child_sessions = tuple(
            unit.session_id
            for plan in invocation.child_plans.values()
            for unit in plan.units
            if self._repository.state(unit.session_id).invocation is not None
        )
        if child_sessions:
            recovered = await asyncio.gather(
                *(
                    self._recover_session(
                        child,
                        seen,
                        wait_for_boundary=(
                            wait_for_boundary
                            and child in target_path
                        ),
                        target_path=target_path,
                        clean=clean,
                    )
                    for child in child_sessions
                ),
                return_exceptions=True,
            )
            for child_session_id, outcome in zip(
                child_sessions, recovered, strict=True
            ):
                if not isinstance(outcome, BaseException):
                    continue
                child = self._repository.state(child_session_id).invocation
                if isinstance(outcome, asyncio.CancelledError) and (
                    child is not None and child.terminal
                ):
                    # Await fail-fast may deliberately cancel a sibling drive
                    # while the graph recovery coordinator is awaiting it.
                    continue
                raise outcome
        state = self._repository.state(session_id)
        invocation = state.invocation
        assert invocation is not None
        if invocation.terminal:
            await self._settle_child(session_id, invocation.id)
            return
        admitted = self._recovering.get(self._root_session_id(session_id))
        if admitted is not None:
            # The handshake/preflight is complete. External Waits may resume
            # while recovery is still awaiting other running graph branches.
            admitted.add(session_id)
        self._refresh_wait_session(session_id)
        self._schedule_waits(self._root_session_id(session_id))
        if invocation.status == "settling":
            await self._finish_settling(session_id)
        if invocation.status == "running":
            task = self._task_runtime.task(session_id) or self._start_drive(
                workflow, session_id, invocation.id, None, None
            )
            if wait_for_boundary:
                await task
        await self._settle_child(session_id, invocation.id)

    async def _accept_recovered_child_invocations(
        self, parent_session_id: str, parent_invocation_id: str
    ) -> None:
        """Close every opened Child admission before recovery drives it."""

        parent = self._repository.state(parent_session_id).invocation
        assert parent is not None and parent.id == parent_invocation_id
        candidates = tuple(
            (creation_id, unit.unit_index, unit.session_id)
            for creation_id, plan in parent.child_plans.items()
            for unit in plan.units
            if unit.phase == "opened"
        )
        for creation_id, unit_index, child_session_id in candidates:
            current = self._repository.state(parent_session_id).invocation
            assert current is not None and current.id == parent_invocation_id
            plan = current.child_plans.get(creation_id)
            if plan is None or unit_index >= len(plan.units):
                continue
            unit = plan.units[unit_index]
            if unit.phase != "opened":
                continue
            child = self._repository.state(child_session_id).invocation
            if child is None:
                continue
            await self._emit_child_transition(
                parent_session_id,
                parent_invocation_id,
                ChildInvocationPhaseChanged(
                    creation_id, unit_index, "accepted"
                ),
            )

    @staticmethod
    def _recovery_error(
        workflow: WorkflowIR, state: RuntimeState
    ) -> RuntimeErrorInfo | None:
        invocation = state.invocation
        if invocation is None:
            return RuntimeErrorInfo("RecoveryStateInvalid", "Invocation is missing.")
        for occurrence in invocation.scheduler.occurrences.values():
            if occurrence.status not in {"running", "waiting"}:
                continue
            node = workflow.node(occurrence.node_id)
            latest_calls = {call.unit_index: call for call in invocation.scheduler.operator_calls.values()
                if call.occurrence_id == occurrence.id}
            if occurrence.execution.fault is not None or any(
                call.status == "failed" and call.retry_at_us is None
                and call.error is not None and call.error.type != "CancelledError"
                for call in latest_calls.values()
            ):
                continue
            unknown_calls = [call for call in latest_calls.values()
                if call.occurrence_id == occurrence.id and not (isinstance(node.executable, (CommandIR, Wait)) and call.operator_id == node.executable.id) and (call.status in {"running", "lost"}
                    or (call.status == "failed" and call.error is not None and call.error.type == "CancelledError"))]
            stages = occurrence.execution.completed_stages
            child_hooks_pending = isinstance(node.executable, (CommandIR, Wait)) and bool(latest_calls) and all(
                call.status == 'completed' for call in latest_calls.values()) and (
                (node.map is not None and node.map.aggregate is not None and "aggregated" not in stages)
                or (node.output_binding is not None and "output_bound" not in stages)
                or (any(edge.condition is not None for edge in workflow.outgoing(node.id)) and "routing_resolved" not in stages)
            )
            if not unknown_calls and not child_hooks_pending:
                continue
            recovery = node.recovery_mode
            if recovery.mode == "never":
                return RuntimeErrorInfo(
                    "RecoveryNotAllowed",
                    f"Node {occurrence.node_id!r} does not permit crash replay.",
                )
            if occurrence.recovery_attempts >= recovery.max_attempts:
                return RuntimeErrorInfo(
                    "RecoveryAttemptsExceeded",
                    f"Node {occurrence.node_id!r} exhausted crash recovery attempts.",
                )
        return None

    async def _resident_invocations(self) -> tuple[InvocationRef, ...]:
        refs: list[InvocationRef] = []
        for session_id in self._root_session_ids():
            invocation = self._repository.state(session_id).invocation
            if invocation is not None:
                refs.append(self._ref_for_invocation(session_id, invocation))
        return tuple(refs)

    async def _capture_graph_locked(self, root: str) -> RuntimeGraphCheckpoint:
        sessions = (root, *self._descendant_sessions(root))
        await self._settle_runtime_commits(sessions)
        # ACK settlement may publish previously pending ownership.
        sessions = (root, *self._descendant_sessions(root))
        await self._settle_runtime_commits(sessions)
        await self._collect_resume_receipts(root)
        captured_at = self._clock_us()
        return RuntimeGraphCheckpoint(root, tuple(
            self._repository.capture_checkpoint(sid, captured_at_us=captured_at)
            for sid in sessions if self._repository.state(sid).session is not None))

    async def _unload_session(self, ref: InvocationRef, *, capture_checkpoint: bool = False, expected_version: tuple | None = None) -> RuntimeGraphCheckpoint | None:
        ref = self._control_ref(ref)
        self._state_for_ref(ref)
        root = ref.session_id
        async with self._graph_gate(root):
            await self._check_unloadable(ref)
            if expected_version is not None and self._graph_version(root) != expected_version:
                raise RuntimeTransitionError("CHECKPOINT_GRAPH_CHANGED", "Graph advanced after Checkpoint capture.")
            checkpoint = await self._capture_graph_locked(root) if capture_checkpoint else None
            self._discard_graph_sessions((root, *self._descendant_sessions(root)))
            return checkpoint

    def _discard_graph_sessions(self, sessions: tuple[str, ...]) -> None:
        self._pause_fences.difference_update(sessions)
        retired = set(sessions)
        invocation_ids = {
            sid: inv.id for sid in sessions
            if (inv := self._repository.state(sid).invocation) is not None
        }
        # Repository validates all pending commits before discarding any State.
        # Retire transient resources only after that atomic operation succeeds.
        self._repository.discard_states(sessions)
        self._forget_wait_sessions(sessions)
        for sid in sessions:
            if (invocation_id := invocation_ids.get(sid)) is not None:
                self._discard_user_events(invocation_id)
            self._task_runtime.release_wake_event(sid)
            self._retire_session_coordination(sid)
            self._result_leases.pop(sid, None)
            self._residency_sizes.pop(sid, None)
            self._boundary_events.pop(sid, None)
            self._boundary_revisions.pop(sid, None)
            self._drive_errors.pop(sid, None)
        self._child_owners = {k: v for k, v in self._child_owners.items() if k not in retired and v[0] not in retired}
        self._resume_receipt_targets.difference_update(retired)
        self._signal_receipt_targets.difference_update(retired)

    async def _load_checkpoint(self, checkpoint: RuntimeGraphCheckpoint | AppCheckpoint) -> CheckpointLoadResult:
        graphs = checkpoint.graphs if isinstance(checkpoint, AppCheckpoint) else (checkpoint,) if isinstance(checkpoint, RuntimeGraphCheckpoint) else None
        if graphs is None:
            raise TypeError("checkpoint must be RuntimeGraphCheckpoint or AppCheckpoint.")
        if not graphs:
            return CheckpointLoadResult(())
        # Revalidate the public boundary before any repository mutation.
        from ..runtime.graph_checkpoint import validate_graph
        AppCheckpoint(tuple(graphs))
        all_states = {}
        for graph in graphs:
            states = {item.session_id: item.state for item in graph.sessions}
            validate_graph(graph.root_session_id, states)
            all_states.update(states)
        for state in all_states.values():
            if state.invocation is not None:
                workflow = self._workflows.get(state.invocation.workflow_revision_id)
                if workflow is not None:
                    validate_signal_workflow(state.invocation, workflow)
        existing = set(self._repository.session_ids())
        for sid, state in all_states.items():
            if sid in existing and self._repository.state(sid) != state:
                raise RuntimeTransitionError("CHECKPOINT_SESSION_CONFLICT", "Checkpoint conflicts with resident State.")
        for graph in graphs:
            root = graph.root_session_id
            if any(item.session_id in existing and self._root_session_id(item.session_id) != root
                   for item in graph.sessions):
                raise RuntimeTransitionError("CHECKPOINT_SESSION_CONFLICT", "Loading cannot adopt another resident Root graph.")
            if root in self._child_owners:
                raise RuntimeTransitionError("CHECKPOINT_SESSION_CONFLICT", "Graph root is already owned.")
            if root in existing:
                resident = {root, *self._descendant_sessions(root)} & existing
                if resident != {item.session_id for item in graph.sessions}:
                    raise RuntimeTransitionError("CHECKPOINT_SESSION_CONFLICT", "Checkpoint cannot replace part of a resident graph.")
        affected = {self._root_session_id(sid) for sid in all_states}
        if any(self._task_runtime.is_live(sid) for sid in all_states) or any(
            self._result_leases.get(root, 0) or root in self._recovering or (root in self._graph_gates and not self._graph_gates[root].idle)
            for root in affected):
            raise RuntimeTransitionError("CHECKPOINT_SESSION_LIVE", "Checkpoint cannot replace a live graph.")
        combined = {sid: self._repository.state(sid) for sid in existing}
        combined.update(all_states)
        self._validate_checkpoint_relationships(combined)
        self._repository.install_states(all_states)
        self._rebuild_child_owners()
        return CheckpointLoadResult(tuple(self._ref_for_invocation(g.root_session_id, all_states[g.root_session_id].invocation) for g in graphs))

    @staticmethod
    def _validate_checkpoint_relationships(
        states: Mapping[str, RuntimeState],
    ) -> None:
        """Validate durable parent claims without requiring Workflow code."""

        claims: dict[str, tuple[str, str, int, str, str, str]] = {}
        for parent_session_id, state in states.items():
            parent = state.invocation
            if parent is None:
                continue
            for creation_id, plan in parent.child_plans.items():
                for unit in plan.units:
                    claim = (
                        parent_session_id,
                        creation_id,
                        unit.unit_index,
                        unit.invocation_id,
                        plan.workflow_id,
                        plan.workflow_revision_id,
                    )
                    previous = claims.get(unit.session_id)
                    if previous is not None and previous != claim:
                        raise RuntimeTransitionError(
                            "CHECKPOINT_CHILD_OWNERSHIP_CONFLICT",
                            "One Child Session is claimed by multiple parents.",
                        )
                    claims[unit.session_id] = claim
                    child_state = states.get(unit.session_id)
                    child = (
                        child_state.invocation if child_state is not None else None
                    )
                    if child is not None and (
                        child.id != unit.invocation_id
                        or child.workflow_id != plan.workflow_id
                        or child.workflow_revision_id != plan.workflow_revision_id
                        or (not unit.input_released and not isinstance(child, ChildResult) and child.input != unit.input)
                    ):
                        raise RuntimeTransitionError(
                            "CHECKPOINT_CHILD_IDENTITY_MISMATCH",
                            "Child Session checkpoint does not match its parent plan.",
                        )

    async def _close(self, *, capture_checkpoint: bool = False) -> AppCheckpoint | None:
        async with self._runtime_resource_lock:
            checkpoint = await self._close_operation(capture_checkpoint=capture_checkpoint)
            if self._runtime_resource_context is not None:
                context, self._runtime_resource_context = self._runtime_resource_context, None
                try:
                    await context.__aexit__(None, None, None)
                except BaseException as error:
                    # Cleanup failures must not leave the Runtime loop or pool
                    # alive after successful quiescence and checkpoint capture.
                    self._runtime_resource_error = error
            return checkpoint

    async def _close_operation(self, *, capture_checkpoint: bool = False) -> AppCheckpoint | None:
        """Quiesce owners and settle Events, optionally capturing resident Sessions."""
        for timer in self._wait_timers.values():
            timer.cancel()
        self._wait_timers.clear()
        pumps = tuple(self._wait_pumps.values())
        for task in pumps:
            task.cancel()
        if pumps:
            await asyncio.gather(*pumps, return_exceptions=True)

        pauses = tuple(self._pause_operations.values())
        for task in pauses:
            task.cancel()
        if pauses:
            await asyncio.gather(*pauses, return_exceptions=True)

        await self._task_runtime.cancel_all()
        if self._command_cancel_tasks:
            await asyncio.gather(*tuple(self._command_cancel_tasks.values()), return_exceptions=True)
        for session_id in self._repository.session_ids():
            settled = await self._repository.settle(session_id)
            if isinstance(settled, RuntimeEvent):
                self._publish_ownership(settled)
            self._finish_admission_retirement(session_id)
        await self._flush_user_events()
        await self._discard_incomplete_sessions()
        if not capture_checkpoint:
            return None
        graphs = []
        for root in self._root_session_ids():
            async with self._graph_gate(root):
                graphs.append(await self._capture_graph_locked(root))
        if sum(len(graph.sessions) for graph in graphs) != len(self._repository.session_ids()):
            raise RuntimeTransitionError("CHILD_GRAPH_CYCLE", "Resident Sessions do not form complete Root graphs.")
        return AppCheckpoint(tuple(graphs))

    # ------------------------------------------------------------------
    # Task, Event, Trace and Checkpoint coordination

    def _start_drive(
        self,
        workflow: WorkflowIR,
        session_id: str,
        invocation_id: str,
        capacity: asyncio.Semaphore | None,
        gate: asyncio.Event | None,
    ) -> asyncio.Task[None]:
        existing = self._task_runtime.task(session_id)
        if existing is not None:
            return existing

        async def drive() -> None:
            if gate is not None:
                await gate.wait()
            if capacity is None:
                await self._workflow_executor.drive(workflow, session_id)
            else:
                async with capacity:
                    await self._workflow_executor.drive(workflow, session_id)
            current = self._repository.state(session_id).invocation
            if current is not None and current.stopping:
                await self._cancel_descendants(
                    session_id,
                    "Parent Invocation did not complete successfully.",
                )
            await self._finish_settling(session_id, body_stopped=True)
            await self._settle_child(session_id, invocation_id)
            await self._collect_resume_receipts(self._root_session_id(session_id))

        async def run() -> None:
            try:
                await drive()
            except asyncio.CancelledError:
                raise
            except BaseException as error:
                # Publish failure before Task completion can be observed by a waiter.
                self._drive_errors[session_id] = error
                raise

        task = asyncio.create_task(run())
        self._drive_errors.pop(session_id, None)
        self._task_runtime.track(session_id, task)
        def finished(done):
            self._notify_boundary(self._root_session_id(session_id))
        task.add_done_callback(finished)
        return task

    async def _finish_settling(self, session_id: str, *, body_stopped: bool = False) -> None:
        """Commit the chosen outcome only after business work and ownership settle."""
        inv = self._repository.state(session_id).invocation
        if inv is None or inv.status != "settling" or self._remaining_children(session_id):
            return
        root = self._root_session_id(session_id)
        async with self._graph_gate(root).shared(), self._session_transition_lock(session_id):
            await self._settle_runtime_commits((session_id,))
            inv = self._repository.state(session_id).invocation
            if inv is None or inv.status != "settling" or self._remaining_children(session_id):
                return
            if self._task_runtime.is_live(session_id) and not body_stopped:
                return
            payload = (InvocationCompleted(inv.output) if inv.pending_outcome == "completed"
                       else InvocationFailed(inv.error) if inv.pending_outcome == "failed"
                       else InvocationCancelled(inv.cancel_reason))
            await self._emit_locked(session_id, inv.id, payload, finalizing=True)

    async def _compact_child(self, session_id: str) -> None:
        """Retain the result and ownership after the Child's business work stops."""
        inv = self._repository.state(session_id).invocation
        if inv is None or isinstance(inv, ChildResult) or not inv.terminal or self._remaining_children(session_id):
            return
        owner = self._parent_plan(session_id, inv.id)
        task = self._task_runtime.task(session_id)
        if owner is None or (task is not None and task is not asyncio.current_task()):
            return
        root = self._root_session_id(session_id)
        async with self._graph_gate(root).shared(), self._session_transition_lock(session_id):
            await self._settle_runtime_commits((session_id,))
            inv = self._repository.state(session_id).invocation
            if isinstance(inv, ChildResult):
                return
            parent_sid, creation, index = owner
            parent = self._repository.state(parent_sid).invocation
            await self._emit_locked(session_id, inv.id, ChildCompacted(parent_sid, parent.id, creation, index))

    async def _settle_child(self, session_id: str, invocation_id: str) -> None:
        await self._compact_child(session_id)
        parent_info = self._parent_plan(session_id, invocation_id)
        if parent_info is None:
            return
        parent_session_id, creation_id, unit_index = parent_info
        child_invocation = self._repository.state(session_id).invocation
        if child_invocation is None or not child_invocation.terminal or self._remaining_children(session_id):
            return
        parent = self._repository.state(parent_session_id).invocation
        if parent is None:
            return
        plan = parent.child_plans.get(creation_id)
        if plan is None:
            return
        unit = plan.units[unit_index]
        if unit.phase == "accepted" or (unit.phase not in {'terminal', 'abandoned'} and parent.stopping):
            await self._ensure_child_durable(session_id)
            await self._emit_child_transition(
                parent_session_id,
                parent.id,
                ChildInvocationPhaseChanged(creation_id, unit_index, "terminal"),
            )
            parent = self._repository.state(parent_session_id).invocation
            assert parent is not None
            plan = parent.child_plans[creation_id]
        if parent.status == "settling":
            await self._finish_settling(parent_session_id)
            await self._settle_child(parent_session_id, parent.id)
    async def _settle_unopened_children(self, session_id: str) -> None:
        inv = self._repository.state(session_id).invocation
        if inv is None or not inv.stopping:
            return
        for creation, plan in inv.child_plans.items():
            for unit in plan.units:
                if unit.phase not in {'terminal', 'abandoned'} and self._repository.state(unit.session_id).invocation is None:
                    await self._emit_child_transition(session_id, inv.id,
                        ChildInvocationPhaseChanged(creation, unit.unit_index, 'abandoned'))

    async def _cancel_descendants(
        self, root_session_id: str, reason: str
    ) -> None:
        root = self._root_session_id(root_session_id)
        async with self._graph_gate(root):
            descendants = self._descendant_sessions(root_session_id)
            await self._settle_runtime_commits(descendants)
            for session_id in descendants:
                invocation = self._repository.state(session_id).invocation
                if invocation is not None and not invocation.terminal:
                    await self._emit(session_id, invocation.id, InvocationCancelled(reason))
            tasks = [self._task_runtime.task(session_id) for session_id in descendants]
            for sid, task in zip(descendants, tasks):
                inv = self._repository.state(sid).invocation
                if task is not None and not task.cancelling() and inv.pending_outcome != "failed":
                    task.cancel()
        # Drive finalizers may publish parent markers; never join under the barrier.
        if any(task is not None for task in tasks):
            await asyncio.gather(
                *(task for task in tasks if task is not None), return_exceptions=True,
            )
        for session_id in reversed((root_session_id, *descendants)):
            await self._settle_unopened_children(session_id)
            await self._finish_settling(session_id)
            invocation = self._repository.state(session_id).invocation
            if invocation is not None and invocation.terminal:
                await self._settle_child(session_id, invocation.id)

    async def _emit(
        self,
        session_id: str,
        invocation_id: str | None,
        payload: object,
    ) -> RuntimeEvent:
        root = self._root_session_id(session_id)
        async with self._graph_gate(root).shared():
            async with self._session_transition_lock(session_id):
                return await self._emit_locked(session_id, invocation_id, payload)

    async def _emit_locked(self, session_id, invocation_id, payload, *, finalizing=False):
        """Plan against ACKed State while holding graph admission and the Session lane."""
        settled = await self._repository.settle(session_id)
        if isinstance(settled, RuntimeEvent):
            self._publish_ownership(settled)
            self._finish_admission_retirement(session_id)
            if settled.payload == payload and settled.invocation_id == invocation_id:
                return settled
        state = self._repository.state(session_id)
        graph_delta = None
        if isinstance(payload, WaitResumed) and self._branch_stopping(session_id):
            raise RuntimeTransitionError("INVOCATION_STOPPING", "Cannot resume a stopping branch.")
        if not finalizing and isinstance(payload, (InvocationCompleted, InvocationFailed, InvocationCancelled)):
            inv = state.invocation
            if inv is not None and inv.id == invocation_id:
                if inv.terminal:
                    return None
                outcome = ("completed" if isinstance(payload, InvocationCompleted)
                           else "failed" if isinstance(payload, InvocationFailed) else "cancelled")
                if inv.status == "settling":
                    # First failure/cancellation wins; success may still be cancelled.
                    if inv.pending_outcome in {"failed", "cancelled"} or outcome == "completed":
                        return None
                if inv.status == "settling" or self._remaining_children(session_id) or (outcome != "completed" and self._task_runtime.is_live(session_id)):
                    payload = InvocationSettling(outcome,
                        payload.output if outcome == "completed" else None,
                        payload.error if outcome == "failed" else None,
                        payload.reason if outcome == "cancelled" else None)
        if isinstance(payload, RecoveryApplied):
            payload = RecoveryApplied(
                tuple(item.id for item in state.invocation.scheduler.occurrences.values() if item.status == "running"),
                tuple(item.id for item in state.invocation.scheduler.operator_calls.values() if item.status == "running" and item.operator_id not in SYSTEM_COMMAND_IDS),
            )
        if isinstance(payload, InvocationStarted):
            workflow = self._workflows[payload.workflow_revision_id]
            initial = InvocationState(invocation_id, payload.workflow_id, payload.workflow_revision_id,
                payload.entry_node_id, "running", payload.input, {}, started_at_us=0)
            graph_delta = self._scheduler.initialize(workflow, replace(state, invocation=initial))
        elif isinstance(payload, (NodeCompleted, NodeFailed)):
            workflow = self._workflow_for_state(state)
            occurrence = state.invocation.scheduler.occurrences[payload.occurrence_id]
            source_status = "complete" if isinstance(payload, NodeCompleted) else "error"
            selected = frozenset(
                [item.edge_id for item in occurrence.execution.routing if item.selected
                 and occurrence.execution.routing_source_status == source_status]
                + [edge.id for edge in workflow.outgoing(occurrence.node_id)
                   if edge.on == source_status and edge.condition is None])
            planning_options = {}
            if type(self._scheduler) is Scheduler:
                planning_options['_execution_index'] = self._repository.execution_index(session_id)
            if isinstance(payload, NodeCompleted):
                graph_delta = self._scheduler.complete(workflow, state, payload.occurrence_id,
                    payload.output, selected_edge_ids=selected, **planning_options)
            else:
                graph_delta = self._scheduler.fail(workflow, state, payload.occurrence_id,
                    payload.error, selected_edge_ids=selected, **planning_options)
        user_event_before = self._user_event_before(session_id, payload)
        transition = await self._repository.commit(
            session_id=session_id, invocation_id=invocation_id, payload=payload,
            occurred_at_us=self._clock_us(), scheduler_delta=graph_delta,
            **({'output_node_ids': workflow.exit_node_ids}
               if isinstance(payload, (NodeCompleted, NodeFailed)) else {}),
        )
        self._publish_ownership(transition)
        await self._settle_runtime_commits((session_id,))
        self._queue_user_event_transition(session_id, transition, user_event_before)
        return transition

    def _publish_ownership(self, event):
        if isinstance(event.payload, (GraphResumed, InvocationCompleted, InvocationFailed, InvocationCancelled)):
            self._pause_fences.discard(event.session_id)
        if isinstance(event.payload, (WaitRequested, CommandAwakened, OperatorCallFailed, InvocationCancelled, InvocationFailed, InvocationSettling)):
            self._refresh_wait_session(event.session_id)
        if isinstance(event.payload, SignalAccepted) and event.payload.origin is not None:
            self._signal_receipt_targets.add(event.session_id)
        elif isinstance(event.payload, SignalReceiptReleased):
            if not self._repository.state(event.session_id).invocation.signals['receipts']:
                self._signal_receipt_targets.discard(event.session_id)
        if isinstance(event.payload, WaitResumed) and event.payload.origin is not None:
            self._resume_receipt_targets.add(event.session_id)
        elif isinstance(event.payload, ResumeReceiptReleased):
            if not self._repository.state(event.session_id).invocation.resume_receipts:
                self._resume_receipt_targets.discard(event.session_id)
        self._notify_boundary(self._root_session_id(event.session_id))
        if isinstance(event.payload, ChildInvocationPlanned):
            for unit in event.payload.units:
                self._child_owners[unit.child_session_id] = (
                    event.session_id, event.payload.creation_id, unit.unit_index, unit.child_invocation_id)

    async def _emit_executor_event(self, session_id, invocation_id, payload):
        if isinstance(payload, ChildInvocationPhaseChanged) and payload.phase == 'terminal':
            parent = self._repository.state(session_id).invocation
            unit = parent.child_plans[payload.creation_id].units[payload.unit_index]
            child = self._repository.state(unit.session_id).invocation
            if child is not None and child.stopping and self._remaining_children(unit.session_id):
                await self._cancel_descendants(unit.session_id, "Ancestor Invocation failed or cancelled.")
            await self._compact_child(unit.session_id)
        if isinstance(payload, ChildInvocationPhaseChanged):
            return await self._emit_child_transition(session_id, invocation_id, payload)
        return await self._emit(session_id, invocation_id, payload)

    async def _emit_child_transition(self, session_id, invocation_id, payload):
        """Recheck idempotent internal phase requests inside the parent Session lane."""
        root = self._root_session_id(session_id)
        async with self._graph_gate(root).shared():
            async with self._session_transition_lock(session_id):
                settled = await self._repository.settle(session_id)
                if isinstance(settled, RuntimeEvent):
                    self._publish_ownership(settled)
                parent = self._repository.state(session_id).invocation
                if parent is None or parent.id != invocation_id:
                    return None
                plan = parent.child_plans.get(payload.creation_id)
                if plan is None:
                    return None
                if payload.phase == 'abandoned' and self._repository.state(plan.units[payload.unit_index].session_id).invocation is not None:
                    raise RuntimeTransitionError('CHILD_ALREADY_CREATED', 'An existing Child cannot be abandoned.')
                if payload.phase == 'terminal':
                    unit = plan.units[payload.unit_index]
                    child = self._repository.state(unit.session_id).invocation
                    if child is not None and (not child.terminal or self._remaining_children(unit.session_id)):
                        raise RuntimeTransitionError("CHILDREN_NOT_SETTLED", "Child subtree has not converged.")
                ranks = {'planned': 0, 'opened': 1, 'accepted': 2, 'terminal': 3, 'abandoned': 3}
                if ranks[plan.units[payload.unit_index].phase] >= ranks[payload.phase]:
                    return None
                return await self._emit_locked(session_id, invocation_id, payload)

    @asynccontextmanager
    async def _child_admission(self, parent_session_id, parent_invocation_id):
        """Keep opening and task acceptance on one side of an exclusive graph cut."""
        root = self._root_session_id(parent_session_id)
        async with self._graph_gate(root).shared():
            parent = self._repository.state(parent_session_id).invocation
            if parent is None or parent.id != parent_invocation_id or parent.stopping:
                raise asyncio.CancelledError()
            yield

    async def _ensure_child_durable(self, session_id: str) -> None:
        root = self._root_session_id(session_id)
        async with self._graph_gate(root).shared():
            async with self._session_transition_lock(session_id):
                await self._settle_runtime_commits((session_id,))
        inv = self._repository.state(session_id).invocation
        if inv is not None and inv.status == "settling" and inv.stopping and not self._task_runtime.is_live(session_id):
            await self._cancel_descendants(session_id, "Child Invocation is stopping.")
            await self._finish_settling(session_id)
        await self._compact_child(session_id)

    async def _emit_user(
        self,
        session_id: str,
        invocation_id: str,
        kind: str,
        payload: object,
        occurrence_id: str | None = None,
        *, persist: bool = True,
    ) -> UserEvent:
        # Serialize numbering and sink acceptance across parallel Map units.
        # Live observations neither consume history sequence nor stop after a
        # persistent sink failure. A failed live delivery cannot poison history.
        async with self._user_event_delivery_locks[invocation_id]:
            created = self._user_event_journal.emit(
                session_id=session_id, invocation_id=invocation_id, kind=kind,
                payload=payload, occurrence_id=occurrence_id,
                occurred_at_us=self._clock_us(), persist=persist)
            sink = self._user_event_sink
            if sink is not None and (not persist or invocation_id not in self._user_event_sink_errors):
                try:
                    await sink.append_user_event(created)
                except asyncio.CancelledError:
                    raise
                except BaseException as error:
                    if persist:
                        self._user_event_sink_errors[invocation_id] = error
                    warnings.warn(
                        "User Event sink rejected delivery; canonical Workflow execution continues; "
                        + ("persisted User Events are incomplete." if persist else "transient observation was dropped."),
                        RuntimeWarning, stacklevel=2)
            self._user_event_journal.drain(invocation_id)
            return created


    def _graph_gate(self, root_session_id: str) -> GraphGate:
        gate = self._graph_gates.get(root_session_id)
        if gate is None:
            gate = self._graph_gates[root_session_id] = GraphGate()
        return gate

    def _session_transition_lock(self, session_id):
        lock = self._session_transition_locks.get(session_id)
        if lock is None:
            lock = self._session_transition_locks[session_id] = asyncio.Lock()
        return lock

    def _retire_session_coordination(self, session_id):
        gate = self._graph_gates.get(session_id)
        if gate is not None:
            def discard():
                if self._graph_gates.get(session_id) is gate:
                    self._graph_gates.pop(session_id, None)
            gate.retire(discard)
        lock = self._session_transition_locks.get(session_id)
        if lock is not None and not lock.locked():
            self._session_transition_locks.pop(session_id, None)

    def _acquire_result_lease(self, root_session_id: str) -> None:
        self._result_leases[root_session_id] = (
            self._result_leases.get(root_session_id, 0) + 1
        )


    @staticmethod
    def _public_caller_is_cancelling() -> bool:
        current = asyncio.current_task()
        return current is not None and current.cancelling() > 0

    def _drive_cancelled_at_terminal_boundary(self, ref: InvocationRef) -> bool:
        """Distinguish control-plane drive cancellation from caller cancellation."""

        if self._public_caller_is_cancelling():
            return False
        current = self._repository.state(ref.session_id).invocation
        return (
            current is not None
            and current.id == ref.invocation_id
            and current.terminal
        )

    def _release_result_lease(self, root_session_id: str) -> None:
        remaining = self._result_leases[root_session_id] - 1
        if remaining:
            self._result_leases[root_session_id] = remaining
        else:
            self._result_leases.pop(root_session_id, None)

    async def _settle_runtime_commits(self, session_ids: tuple[str, ...]) -> None:
        for session_id in dict.fromkeys(session_ids):
            settled = await self._repository.settle(session_id)
            if isinstance(settled, RuntimeEvent):
                self._publish_ownership(settled)
            self._finish_admission_retirement(session_id)

    async def _result(self, ref: InvocationRef, *, flush_user_events=True) -> InvocationResult:
        root = self._root_session_id(ref.session_id)
        if flush_user_events:
            await self._flush_user_events({inv.id for sid in (root, *self._descendant_sessions(root))
                                          if (inv := self._repository.state(sid).invocation) is not None})
        async with self._graph_gate(root).shared(), self._session_transition_lock(ref.session_id):
            # Order this result behind publishers in its own Session.
            state = self._state_for_ref(ref)
            invocation = state.invocation
            assert invocation is not None
            waits = self._graph_waits(ref.session_id)
            output = thaw(invocation.output)
            workflow = self._workflows.get(invocation.workflow_revision_id)
            if (
                (invocation.status == "completed" or invocation.pending_outcome == "completed")
                and workflow is not None
                and len(workflow.exit_node_ids) == 1
            ):
                contract = workflow.node(workflow.exit_node_ids[0]).output_contract
                if (
                    contract is not None
                    and _contains_identity_value(contract.annotation)
                ):
                    output = contract.restore(output)
            return InvocationResult(
                ref=ref,
                status=cast(InvocationStatus, invocation.status),
                output=output,
                error=invocation.error,
                waits=waits,
                pending_outcome=invocation.pending_outcome,
                control_state=invocation.control_state,
            )

    # ------------------------------------------------------------------
    # State graph helpers

    def _finish_admission_retirement(self, session_id: str) -> None:
        retirement = self._admission_retirements.get(session_id)
        if retirement is None:
            return
        invocation_id, children, old_invocations = retirement
        current = self._repository.state(session_id).invocation
        if current is not None and current.id == invocation_id:
            self._retire_invocation_graph(session_id, children, old_invocations)
            del self._admission_retirements[session_id]

    def _retire_invocation_graph(
        self,
        root_session_id: str,
        child_session_ids: tuple[str, ...],
        invocation_ids: tuple[str, ...],
    ) -> None:
        """Release the superseded Invocation graph after root replacement."""

        if child_session_ids:
            self._repository.discard_states(child_session_ids)
            for child_session_id in child_session_ids:
                self._child_owners.pop(child_session_id, None)
                self._retire_session_coordination(child_session_id)
                self._task_runtime.release_wake_event(child_session_id)
                self._boundary_events.pop(child_session_id, None)
                self._boundary_revisions.pop(child_session_id, None)
                self._drive_errors.pop(child_session_id, None)
        self._drive_errors.pop(root_session_id, None)
        for invocation_id in invocation_ids:
            self._discard_user_events(invocation_id)

    def _control_ref(
        self, ref: InvocationRef
    ) -> InvocationRef:
        if not isinstance(ref, InvocationRef):
            raise TypeError("Control operations require an InvocationRef.")
        return ref

    def _state_for_ref(
        self, ref: InvocationRef, *, active: bool = False
    ) -> RuntimeState:
        if not isinstance(ref, InvocationRef):
            raise TypeError("Control operations require an InvocationRef.")
        if ref.session_id in self._child_owners:
            raise RuntimeTransitionError("CHILD_CONTROL_FORBIDDEN", "Control operations require a Root Invocation.")
        state = self._repository.state(ref.session_id)
        invocation = state.invocation
        if (
            invocation is None
            or invocation.id != ref.invocation_id
            or invocation.workflow_id != ref.workflow_id
            or invocation.workflow_revision_id != ref.workflow_revision_id
        ):
            raise RuntimeTransitionError(
                "INVOCATION_REF_STALE",
                "InvocationRef does not identify the Session's current Invocation.",
            )
        if active and invocation.status not in {"running", "waiting", "settling"}:
            raise RuntimeTransitionError(
                "INVOCATION_NOT_RUNNING", "Invocation is not running."
            )
        return state

    @staticmethod
    def _ref_for_invocation(
        session_id: str, invocation: InvocationState
    ) -> InvocationRef:
        return InvocationRef(
            session_id=session_id,
            invocation_id=invocation.id,
            workflow_id=invocation.workflow_id,
            workflow_revision_id=invocation.workflow_revision_id,
        )


    def _parent_plan(
        self, child_session_id: str, child_invocation_id: str | None = None
    ) -> tuple[str, str, int] | None:
        owner = self._child_owners.get(child_session_id)
        if owner is None:
            return None
        parent_session_id, creation_id, unit_index, owned_invocation_id = owner
        if (
            child_invocation_id is not None
            and child_invocation_id != owned_invocation_id
        ):
            return None
        parent = self._repository.state(parent_session_id).invocation
        plan = parent.child_plans.get(creation_id) if parent is not None else None
        if plan is None or unit_index >= len(plan.units):
            return None
        unit = plan.units[unit_index]
        if (
            unit.session_id != child_session_id
            or unit.invocation_id != owned_invocation_id
        ):
            return None
        return parent_session_id, creation_id, unit_index

    def _rebuild_child_owners(self) -> None:
        owners: dict[str, tuple[str, str, int, str]] = {}
        for parent_session_id in self._repository.session_ids():
            parent = self._repository.state(parent_session_id).invocation
            if parent is None:
                continue
            for creation_id, plan in parent.child_plans.items():
                for unit in plan.units:
                    previous = owners.get(unit.session_id)
                    owner = (
                        parent_session_id,
                        creation_id,
                        unit.unit_index,
                        unit.invocation_id,
                    )
                    if previous is not None and previous != owner:
                        raise RuntimeTransitionError(
                            "CHILD_GRAPH_MULTIPLE_PARENTS",
                            "One Child Session cannot belong to multiple parent plans.",
                        )
                    owners[unit.session_id] = owner
        self._child_owners = owners
        self._signal_receipt_targets = {sid for sid in self._repository.session_ids()
            if (inv := self._repository.state(sid).invocation) is not None and inv.signals['receipts']}
        self._resume_receipt_targets = {sid for sid in self._repository.session_ids()
            if (inv := self._repository.state(sid).invocation) is not None and inv.resume_receipts}

    def _root_session_id(self, session_id: str) -> str:
        current = session_id
        visited: set[str] = set()
        while current not in visited:
            visited.add(current)
            state = self._repository.state(current)
            invocation = state.invocation
            parent = self._parent_plan(
                current, invocation.id if invocation is not None else None
            )
            if parent is None:
                return current
            current = parent[0]
        raise RuntimeTransitionError(
            "CHILD_GRAPH_CYCLE", "Runtime Child graph contains a cycle."
        )

    def _descendant_sessions(self, root_session_id: str) -> tuple[str, ...]:
        result: list[str] = []
        pending = [root_session_id]
        seen = {root_session_id}
        while pending:
            session_id = pending.pop()
            invocation = self._repository.state(session_id).invocation
            if invocation is None:
                continue
            for plan in invocation.child_plans.values():
                for unit in plan.units:
                    if unit.session_id in seen:
                        continue
                    seen.add(unit.session_id)
                    result.append(unit.session_id)
                    pending.append(unit.session_id)
        return tuple(result)

    def _child_graph_settled(
        self,
        root_session_id: str,
        descendant_session_ids: tuple[str, ...],
    ) -> bool:
        """Return whether a terminal graph has no unfinished Child plan phase."""

        for session_id in (root_session_id, *descendant_session_ids):
            invocation = self._repository.state(session_id).invocation
            if invocation is None:
                owner = self._parent_plan(session_id)
                if owner is None:
                    return False
                parent_sid, creation, index = owner
                if self._repository.state(parent_sid).invocation.child_plans[creation].units[index].phase not in {'terminal', 'abandoned'}:
                    return False
                continue
            if session_id != root_session_id and not invocation.terminal:
                return False
            if any(
                unit.phase not in {'terminal', 'abandoned'}
                for plan in invocation.child_plans.values()
                for unit in plan.units
            ):
                return False
        return True

    def _root_session_ids(self) -> tuple[str, ...]:
        sessions = set(self._repository.session_ids())
        children: set[str] = set()
        for session_id in sessions:
            invocation = self._repository.state(session_id).invocation
            if invocation is None:
                continue
            children.update(
                unit.session_id
                for plan in invocation.child_plans.values()
                for unit in plan.units
                if unit.session_id in sessions
            )
        return tuple(sorted(sessions - children))

    async def _discard_incomplete_sessions(self) -> None:
        incomplete = tuple(
            session_id
            for session_id in self._repository.session_ids()
            if self._repository.state(session_id).invocation is None and session_id not in self._child_owners
        )
        if not incomplete:
            return
        for session_id in incomplete:
            await self._discard_incomplete_session(session_id)

    async def _discard_incomplete_session(self, session_id: str) -> None:
        state = self._repository.state(session_id)
        if state.session is None or state.invocation is not None:
            return
        await self._settle_runtime_commits((session_id,))
        self._repository.discard_states((session_id,))
        self._child_owners.pop(session_id, None)
        self._retire_session_coordination(session_id)

    def _workflow_for_state(self, state: RuntimeState) -> WorkflowIR:
        invocation = state.invocation
        if state.session is None or invocation is None:
            raise RuntimeTransitionError(
                "INVOCATION_UNKNOWN", "Runtime State has no Invocation."
            )
        workflow = self._workflows.get(invocation.workflow_revision_id)
        if workflow is None or workflow.workflow_id != invocation.workflow_id:
            raise RuntimeTransitionError(
                "WORKFLOW_NOT_REGISTERED", "Workflow Revision is not registered."
            )
        return workflow

    def _register_ir(self, workflow: WorkflowIR) -> None:
        closure: list[WorkflowIR] = []
        pending = [workflow]
        seen: dict[str, str] = {}
        while pending:
            current = pending.pop()
            previous_hash = seen.get(current.workflow_revision_id)
            if previous_hash is not None:
                if previous_hash != current.definition_hash:
                    raise RuntimeTransitionError(
                        "WORKFLOW_REVISION_CONFLICT",
                        f"Workflow Revision {current.workflow_revision_id!r} was reused.",
                    )
                continue
            seen[current.workflow_revision_id] = current.definition_hash
            closure.append(current)
            pending.extend(node.executable.workflow for node in reversed(current.nodes)
                if isinstance(node.executable, CommandIR) and node.executable.workflow is not None)


        snapshots: dict[str, WorkflowDefinitionSnapshot] = {}
        capabilities: list[Capability] = []
        staged: dict[str, WorkflowIR] = {}
        for current in closure:
            existing = self._workflows.get(current.workflow_revision_id)
            pending_existing = staged.get(current.workflow_revision_id)
            for candidate in (existing, pending_existing):
                if (
                    candidate is not None
                    and candidate.definition_hash != current.definition_hash
                ):
                    raise RuntimeTransitionError(
                        "WORKFLOW_REVISION_CONFLICT",
                        f"Workflow Revision {current.workflow_revision_id!r} was reused.",
                    )
            staged[current.workflow_revision_id] = current
            snapshots[current.workflow_revision_id] = (
                WorkflowDefinitionSnapshot.from_workflow_ir(current)
            )
            capabilities.extend(
                cast(Capability, node.executable)
                for node in current.nodes
                if isinstance(node.executable, Capability)
            )

        # Capability validation and binding own one Registry transaction.  No
        # definition dictionaries change until the complete IR closure and
        # every nominal implementation contract have passed validation.
        self._operator_registry.bind_capabilities(tuple(capabilities))
        for current in closure:
            self._workflows[current.workflow_revision_id] = current
            self._workflow_definition_snapshots[current.workflow_revision_id] = (
                snapshots[current.workflow_revision_id]
            )
            self._latest_workflow_revision[current.workflow_id] = (
                current.workflow_revision_id
            )

    def _resolve_workflow(self, value: Workflow | str) -> WorkflowIR:
        if isinstance(value, Workflow):
            # The public call was already admitted atomically with App close;
            # compiling here must not be rejected merely because close started
            # after that admission point.
            return self._compile_and_register(value)
        workflow = self._workflows.get(value)
        if workflow is None:
            revision_id = self._latest_workflow_revision.get(value)
            workflow = self._workflows.get(revision_id or "")
        if workflow is None:
            raise RuntimeTransitionError(
                "WORKFLOW_NOT_REGISTERED", f"Workflow {value!r} is not registered."
            )
        return workflow

    def _submit(self, coroutine):
        try:
            # Admission and the transition to ``closing`` are one linearized
            # operation.  A call is therefore either queued before close or
            # rejected; it cannot be lost between the two lifecycle owners.
            with self._close_lock:
                self._ensure_open()
                return self._runtime_loop.submit(coroutine)
        except BaseException:
            coroutine.close()
            raise


    async def _await(self, future):
        return await self._runtime_loop.wait(future)

    def _run(self, coroutine):
        return self._submit(coroutine).result()

    def _ensure_open(self) -> None:
        if self._closed or self._closing:
            raise RuntimeError("AutoAgentApp is closed or closing.")


def _single_entry(workflow: WorkflowIR) -> str:
    if len(workflow.entry_node_ids) != 1:
        raise RuntimeTransitionError(
            "INVOCATION_ENTRY_REQUIRED",
            "Workflow with multiple Entries requires entry_node_id.",
        )
    return workflow.entry_node_ids[0]


def _positive_integer(value: object, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise ValueError(f"{name} must be positive.")


def _contains_identity_value(annotation: object) -> bool:
    if annotation in (InvocationRef, RuntimeHandle, RuntimeObservation, ResumeReceipt, CancelReceipt, TimerResult, SignalReceipt, SignalBatch, SelectResult):
        return True
    return any(_contains_identity_value(item) for item in get_args(annotation))


def _close_timeout(value: float | None) -> None:
    if value is None:
        return
    try:
        finite = math.isfinite(value)
    except (TypeError, OverflowError):
        finite = False
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not finite
        or value < 0
    ):
        raise ValueError("close timeout must be a non-negative number or None.")


__all__ = [
    "AppCheckpoint",
    "AutoAgentApp",
    "CapabilityResolver",
    "CheckpointLoadResult",
    "InvocationRef",
    "InvocationResult",
    "InvocationSubmission",
    "InvocationWait",
]
