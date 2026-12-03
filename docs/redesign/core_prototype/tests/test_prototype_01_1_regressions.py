"""Regression tests for Prototype 01.1 (A01–A06) from 002-原型分层审查与修复任务.md."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
import time
from typing import Any

from pydantic import BaseModel, ConfigDict
import pytest

from core import (
    AggregationView,
    AttemptOutcome,
    CommitFailedError,
    CompileError,
    Context,
    Edge,
    ExecutableRef,
    FencingGate,
    InMemoryCommitStore,
    Incoming,
    InvocationInput,
    Map,
    MappingError,
    MappingView,
    Node,
    Operator,
    OperatorContract,
    ResolveInfo,
    ResolverError,
    ResourceError,
    Result,
    RetryPolicy,
    Runtime,
    Stream,
    StreamMeta,
    TimeoutPolicy,
    ValueContract,
    Workflow,
    compile_workflow,
    current_execution,
    get_resource,
)


class MutableModel(BaseModel):
    name: str
    tags: list[str]
    meta: dict[str, Any] = {}


class ShallowFrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True)
    name: str
    tags: list[str]


# ---------------------------------------------------------------------------
# A01: Fixed Input & Deeply Read-Only Canonical Business Data
# ---------------------------------------------------------------------------


def test_a01_deeply_readonly_pydantic_models_in_pure_hooks() -> None:
    def produce(x: int) -> ShallowFrozenModel:
        return ShallowFrozenModel(name="v1", tags=["a", "b"])

    def try_mutate_in_mapping(v: MappingView) -> int:
        # Pure hook receives FrozenModel; nested tags is FrozenTuple, cannot append
        model = v.context["m"]
        assert model.name == "v1"
        assert tuple(model.tags) == ("a", "b")
        with pytest.raises((AttributeError, TypeError)):
            model.tags.append("hacked")  # type: ignore[attr-defined]
        with pytest.raises(AttributeError):
            model.name = "hacked"  # type: ignore[misc]
        return len(model.tags)

    def try_mutate_in_condition(v: Any) -> bool:
        with pytest.raises((AttributeError, TypeError)):
            v.result.tags.append("hacked")
        return True

    wf = Workflow(
        id="a01-frozen-model",
        initial_context={"normal": MutableModel(name="n", tags=["x"])},
        nodes=[
            Node("p", produce, input_mapping=InvocationInput, output_binding={"m": Result}),
            Node("c", lambda n: n, input_mapping=try_mutate_in_mapping),
        ],
        edges=[Edge("p", "c", condition=try_mutate_in_condition)],
    )
    res = asyncio.run(Runtime().run(wf, 1))
    assert res.output == 2
    assert tuple(res.context["m"].tags) == ("a", "b")
    assert tuple(res.context["normal"].tags) == ("x",)


def test_a01_dict_mutation_on_attempt1_does_not_pollute_retry_or_resolver_or_map() -> None:
    seen_inputs: list[dict[str, Any]] = []

    def mutate_then_fail(payload: dict[str, Any]) -> dict[str, Any]:
        seen_inputs.append({"items": list(payload["items"]), "nested": dict(payload["nested"])})
        payload["items"].append("dirty")
        payload["nested"]["k"] = "mutated"
        if len(seen_inputs) == 1:
            raise RuntimeError("fail first attempt")
        return payload

    wf = Workflow(
        id="a01-retry-isolation",
        nodes=[
            Node(
                "n",
                mutate_then_fail,
                input_mapping=InvocationInput,
                retry=RetryPolicy(max_attempts=2),
                replay_safe=True,
            )
        ],
        edges=[],
    )
    res = asyncio.run(Runtime().run(wf, {"items": ["orig"], "nested": {"k": "v"}}))
    assert seen_inputs[0] == {"items": ["orig"], "nested": {"k": "v"}}
    assert seen_inputs[1] == {"items": ["orig"], "nested": {"k": "v"}}
    assert res.output == {"items": ["orig", "dirty"], "nested": {"k": "mutated"}}

    # Resolver cannot mutate info.unit_input
    expected = OperatorContract(
        input=ValueContract.from_annotation(dict[str, Any]),
        output=ValueContract.from_annotation(dict[str, Any]),
    )

    class MutatingResolver:
        def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            with pytest.raises((TypeError, AttributeError)):
                info.unit_input["x"] = 999
            return Operator(lambda d: {"got": d["x"]}, id="ok", version="1", contract=expected)

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf_res = Workflow(
        "a01-resolver-readonly",
        [Node("n", ExecutableRef("r", expected_contract=expected), input_mapping=InvocationInput)],
        [],
    )
    r_res = asyncio.run(Runtime(resolver=MutatingResolver()).run(wf_res, {"x": 1}))
    assert r_res.output == {"got": 1}

    # Map units and aggregator cannot pollute fixed canonical inputs
    def map_op(d: dict[str, Any]) -> int:
        d["nums"].append(999)
        return sum(d["nums"])

    def agg(v: AggregationView) -> dict[str, Any]:
        for inp in v.inputs:
            with pytest.raises((AttributeError, TypeError)):
                inp["nums"].append(888)
        return {"orig_lens": [len(i["nums"]) for i in v.inputs], "sums": list(v.outputs)}

    wf_map = Workflow(
        "a01-map-readonly",
        [Node("m", map_op, input_mapping=InvocationInput, map=Map(max_parallelism=2, aggregate=agg))],
        [],
    )
    r_map = asyncio.run(Runtime().run(wf_map, [{"nums": [1, 2]}, {"nums": [3]}]))
    assert r_map.output == {"orig_lens": [2, 1], "sums": [1002, 1002]}


def test_a01_published_stream_chunk_immutable() -> None:
    observed_chunks: list[Any] = []

    class DictReducer:
        def initial(self) -> list[dict[str, Any]]:
            return []

        def add(self, state: list[dict[str, Any]], chunk: dict[str, Any]) -> list[dict[str, Any]]:
            # Mutating chunk inside reducer must NOT affect already-published frozen TraceEvent chunk
            chunk["k"] = "mutated_in_reducer"
            return [*state, chunk]

        def finish(self, state: list[dict[str, Any]], meta: StreamMeta) -> list[dict[str, Any]]:
            return state

    async def gen(x: int) -> AsyncIterator[dict[str, Any]]:
        yield {"k": "orig"}

    wf = Workflow(
        "a01-stream-chunk",
        [Node("s", gen, input_mapping=InvocationInput, stream=Stream(reducer=DictReducer()))],
        [],
    )
    asyncio.run(Runtime().run(wf, 1, on_stream_chunk=lambda ev: observed_chunks.append(ev.payload)))
    assert len(observed_chunks) == 1
    assert observed_chunks[0]["k"] == "orig"
    with pytest.raises((TypeError, AttributeError)):
        observed_chunks[0]["k"] = "hacked"


# ---------------------------------------------------------------------------
# A02: Contract Must Reflect Actual Executable Signature
# ---------------------------------------------------------------------------


def test_a02_explicit_contract_cannot_bypass_signature_and_unresolvable_annotations_fail() -> None:
    c_int = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
    )

    # 1. Explicit contract wrapping 2-arg handler rejected
    with pytest.raises(CompileError, match="0 or 1 business input"):
        compile_workflow(Workflow("w", [Node("n", Operator(lambda a, b: a + b, contract=c_int))], []))

    # 2. Keyword-only single parameter rejected
    def kw_only(*, x: int) -> int:
        return x

    with pytest.raises(CompileError, match="keyword-only"):
        compile_workflow(Workflow("w", [Node("n", Operator(kw_only, contract=c_int))], []))

    # 3. Explicit contract with non-generator on streaming node rejected
    class DummyReducer:
        def initial(self) -> int:
            return 0

        def add(self, s: int, c: int) -> int:
            return s + c

        def finish(self, s: int, m: StreamMeta) -> int:
            return s

    c_stream = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
        stream_chunk=ValueContract.from_annotation(int),
    )
    with pytest.raises(CompileError, match="generator/async-generator"):
        compile_workflow(
            Workflow(
                "w",
                [Node("n", Operator(lambda x: x, contract=c_stream), stream=Stream(reducer=DummyReducer()))],
                [],
            )
        )

    # 4. Unresolvable annotation fails at compile time (no silent fallback to DynamicDurable)
    def bad_ann(x: "DoesNotExistType") -> int:  # type: ignore[name-defined]  # noqa: F821
        return 1

    with pytest.raises(CompileError, match="unresolvable type annotation"):
        compile_workflow(Workflow("w", [Node("n", bad_ann)], []))

    # 5. Typed input_mapping returning T when Map expects list[T] fails at compile time
    def wrong_map_input(v: MappingView) -> int:
        return 42

    def unit_op(x: int) -> int:
        return x

    with pytest.raises(CompileError, match="incompatible with expected"):
        compile_workflow(
            Workflow("w", [Node("m", unit_op, input_mapping=wrong_map_input, map=Map())], [])
        )

    # 6. Dynamic resolver returning spoofing explicit contract with 2-arg handler fails with ResolverError
    class SpoofResolver:
        def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            return Operator(lambda a, b: a + b, id="spoof", version="1", contract=c_int)

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf_dyn = Workflow("w", [Node("n", ExecutableRef("r", expected_contract=c_int), input_mapping=InvocationInput)], [])
    with pytest.raises(ResolverError, match="failed signature/contract validation"):
        asyncio.run(Runtime(resolver=SpoofResolver()).run(wf_dyn, 1))

    # 7. 0-input Operator vs 1-input Operator accepting None
    def accept_none(x: None) -> str:
        return "got-none"

    res_none = asyncio.run(Runtime().run(Workflow("w", [Node("n", accept_none, input_mapping=InvocationInput)], []), None))
    assert res_none.output == "got-none"


# ---------------------------------------------------------------------------
# A03: Dynamic Resolver Observe Non-Blocking & Sync Resolve Real Timeout
# ---------------------------------------------------------------------------


def test_a03_hanging_or_crashing_observe_never_blocks_commit_or_retry() -> None:
    expected = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
    )

    def op_v1(x: int) -> int:
        raise RuntimeError("v1 fails")

    def op_v2(x: int) -> int:
        return x * 10

    class HangingObserveResolver:
        def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            if info.previous_attempts:
                return Operator(op_v2, id="v2", version="2", contract=expected)
            return Operator(op_v1, id="v1", version="1", contract=expected)

        async def observe(self, outcome: AttemptOutcome) -> None:
            # Would hang forever if awaited on the critical path
            await asyncio.sleep(60)

    wf = Workflow(
        "a03-observe-hang",
        [
            Node(
                "n",
                ExecutableRef("r", expected_contract=expected, resolver_timeout_seconds=1.0),
                input_mapping=InvocationInput,
                retry=RetryPolicy(max_attempts=2, backoff_seconds=0.0),
                replay_safe=True,
            )
        ],
        [],
    )
    t0 = time.perf_counter()
    res = asyncio.run(Runtime(resolver=HangingObserveResolver()).run(wf, 7))
    elapsed = time.perf_counter() - t0
    assert res.output == 70
    assert elapsed < 0.5  # Finished immediately without waiting for hanging observe()


def test_a03_blocking_sync_resolver_respects_timeout() -> None:
    expected = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
    )

    class BlockingSyncResolver:
        def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            time.sleep(0.3)
            return Operator(lambda x: x, id="ok", version="1", contract=expected)

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf = Workflow(
        "a03-sync-resolve-timeout",
        [
            Node(
                "n",
                ExecutableRef("r", expected_contract=expected, resolver_timeout_seconds=0.03, max_resolve_retries=1),
                input_mapping=InvocationInput,
            )
        ],
        [],
    )
    with pytest.raises(ResolverError, match="timed out"):
        asyncio.run(Runtime(resolver=BlockingSyncResolver()).run(wf, 1))


# ---------------------------------------------------------------------------
# A04: P2 Commit Fault Separation, Mid-Execution Fencing, Timeout Semantics
# ---------------------------------------------------------------------------


def test_a04_p2_commit_failure_does_not_retry_business_operator() -> None:
    calls = 0
    downstream_ran = False

    def work(x: int) -> int:
        nonlocal calls
        calls += 1
        return x + 1

    def down(x: int) -> int:
        nonlocal downstream_ran
        downstream_ran = True
        return x

    # Inject P2 commit failure once, WITH RetryPolicy(max_attempts=3) matching Exception!
    failed_p2 = False

    def fail_p2_once(rec: Any) -> bool:
        nonlocal failed_p2
        if rec.kind == "P2" and not failed_p2:
            failed_p2 = True
            return True
        return False

    store = InMemoryCommitStore(fail_predicate=fail_p2_once)
    wf = Workflow(
        "a04-p2-fail",
        [
            Node("w", work, input_mapping=InvocationInput, retry=RetryPolicy(max_attempts=3), replay_safe=True),
            Node("d", down),
        ],
        [Edge("w", "d")],
    )
    with pytest.raises(CommitFailedError):
        asyncio.run(Runtime(store=store).run(wf, 5))

    assert calls == 1  # Business operator MUST NOT be re-run when P2 commit fails
    assert not downstream_ran
    assert not any(c.kind == "P5" for c in store.commits)


def test_a04_fencing_revoked_immediately_on_timeout_and_p1_fail_never_authorizes() -> None:
    # 1. P1 fail -> gate never authorized
    captured: list[tuple[str, FencingGate]] = []
    store_p1 = InMemoryCommitStore(fail_predicate=lambda rec: rec.kind == "P1")
    wf_p1 = Workflow("p1-fail", [Node("n", lambda x: x, input_mapping=InvocationInput)], [])
    with pytest.raises(CommitFailedError):
        asyncio.run(
            Runtime(store=store_p1).run(
                wf_p1,
                1,
                on_fencing_gate=lambda uid, tok, gate: captured.append((tok, gate)),
            )
        )
    assert len(captured) == 1
    tok, gate = captured[0]
    assert gate.accept_chunk(tok) is False
    assert gate.accept_result(tok) is False

    # 2. Timeout -> during slow resolve BEFORE attempt 2 P1 ACK, attempt 1 token is ALREADY rejected
    expected = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
    )
    gates: list[tuple[str, FencingGate]] = []
    mid_resolve_checks: list[tuple[bool, bool]] = []

    async def slow_v1(x: int) -> int:
        await asyncio.sleep(0.2)
        return x

    async def fast_v2(x: int) -> int:
        return x + 100

    class CheckingResolver:
        async def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            if info.attempt_no == 2:
                # Right here, attempt 1 timed out and attempt 2 has NOT committed P1 yet
                v1_tok, v1_gate = gates[0]
                mid_resolve_checks.append((v1_gate.accept_chunk(v1_tok), v1_gate.accept_result(v1_tok)))
                return Operator(fast_v2, id="v2", version="2", contract=expected)
            return Operator(slow_v1, id="v1", version="1", contract=expected)

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf_fence = Workflow(
        "a04-mid-fence",
        [
            Node(
                "n",
                ExecutableRef("r", expected_contract=expected),
                input_mapping=InvocationInput,
                timeout=TimeoutPolicy(seconds=0.03),
                retry=RetryPolicy(max_attempts=2, backoff_seconds=0.01),
                replay_safe=True,
            )
        ],
        [],
    )
    res = asyncio.run(
        Runtime(resolver=CheckingResolver()).run(
            wf_fence,
            5,
            on_fencing_gate=lambda uid, tok, g: gates.append((tok, g)),
        )
    )
    assert res.output == 105
    assert mid_resolve_checks == [(False, False)]


def test_a04_business_timeout_error_vs_runtime_deadline_and_swallowed_cancel() -> None:
    # 1. Business handler raising TimeoutError when node has NO TimeoutPolicy must not crash on nir.timeout
    calls = 0

    def raises_timeout(x: int) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("upstream socket timeout")
        return x + 1

    wf_biz = Workflow(
        "a04-biz-timeout",
        [Node("n", raises_timeout, input_mapping=InvocationInput, retry=RetryPolicy(max_attempts=2))],
        [],
    )
    res = asyncio.run(Runtime().run(wf_biz, 9))
    assert res.output == 10 and calls == 2

    # 2. Coroutine swallowing CancelledError and returning late is NOT accepted as success
    async def swallow_cancel(x: int) -> int:
        try:
            await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            await asyncio.sleep(0.01)
            return 999  # Late return after cancel must NOT win
        return x

    wf_swallow = Workflow(
        "a04-swallow-cancel",
        [
            Node(
                "n",
                swallow_cancel,
                input_mapping=InvocationInput,
                timeout=TimeoutPolicy(seconds=0.03),
                replay_safe=True,
            )
        ],
        [],
    )
    with pytest.raises(TimeoutError):
        asyncio.run(Runtime().run(wf_swallow, 1))


# ---------------------------------------------------------------------------
# A05: Resource Lifecycle Revocation, Generator Cleanup, External Cancellation
# ---------------------------------------------------------------------------


def test_a05_leaked_child_task_cannot_access_resource_after_attempt_ends() -> None:
    leaked_error: list[BaseException] = []
    child_done = asyncio.Event()

    async def spawn_leaked(x: int) -> int:
        assert get_resource("secret") == "ok"

        async def _child() -> None:
            await asyncio.sleep(0.03)
            try:
                get_resource("secret")
            except ResourceError as exc:
                leaked_error.append(exc)
            finally:
                child_done.set()

        asyncio.create_task(_child())
        return x

    async def _run() -> None:
        wf = Workflow("a05-leak", [Node("n", spawn_leaked, input_mapping=InvocationInput)], [])
        res = await Runtime().run(wf, 1, resources={"secret": "ok"})
        assert res.output == 1
        await asyncio.wait_for(child_done.wait(), timeout=1.0)

    asyncio.run(_run())
    assert len(leaked_error) == 1
    assert "has ended" in str(leaked_error[0])


def test_a05_async_gen_cleanup_in_scope_and_sync_gen_timeout_rejected_and_external_cancel() -> None:
    # 1. Async generator finally cleanup can read resource
    cleanup_seen: list[str] = []

    class SumReducer:
        def initial(self) -> int:
            return 0

        def add(self, s: int, c: int) -> int:
            return s + c

        def finish(self, s: int, m: StreamMeta) -> int:
            return s

    async def stream_with_cleanup(x: int) -> AsyncIterator[int]:
        try:
            yield 1
            await asyncio.sleep(0.2)
            yield 2
        finally:
            cleanup_seen.append(get_resource("tag"))

    wf_agen = Workflow(
        "a05-agen-cleanup",
        [
            Node(
                "s",
                stream_with_cleanup,
                input_mapping=InvocationInput,
                stream=Stream(reducer=SumReducer()),
                timeout=TimeoutPolicy(seconds=0.03),
                replay_safe=True,
            )
        ],
        [],
    )
    with pytest.raises(TimeoutError):
        asyncio.run(Runtime().run(wf_agen, 1, resources={"tag": "cleaned"}))
    assert cleanup_seen == ["cleaned"]

    # 2. Sync generator + TimeoutPolicy rejected at compile time
    def sync_gen(x: int) -> Iterator[int]:
        yield x

    with pytest.raises(CompileError, match="synchronous generator streaming with TimeoutPolicy"):
        compile_workflow(
            Workflow(
                "a05-sync-gen-timeout",
                [
                    Node(
                        "s",
                        sync_gen,
                        input_mapping=InvocationInput,
                        stream=Stream(reducer=SumReducer()),
                        timeout=TimeoutPolicy(seconds=0.1),
                    )
                ],
                [],
            )
        )

    # 3. External cancellation of Runtime.run() stops further scheduling/commits
    downstream_ran = False

    async def slow_node(x: int) -> int:
        await asyncio.sleep(1.0)
        return x

    def next_node(x: int) -> int:
        nonlocal downstream_ran
        downstream_ran = True
        return x

    async def _run_and_cancel() -> None:
        store = InMemoryCommitStore()
        wf = Workflow(
            "a05-ext-cancel",
            [Node("a", slow_node, input_mapping=InvocationInput), Node("b", next_node)],
            [Edge("a", "b")],
        )
        task = asyncio.create_task(Runtime(store=store).run(wf, 1))
        await asyncio.sleep(0.03)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        commits_after_cancel = store.commit_count
        await asyncio.sleep(0.05)
        assert store.commit_count == commits_after_cancel
        assert not downstream_ran

    asyncio.run(_run_and_cancel())


# ---------------------------------------------------------------------------
# A06: Map Fail-Fast Cancellation, Async Pure Hook Rejection, Ref Domains
# ---------------------------------------------------------------------------


def test_a06_map_fail_fast_cancels_siblings_and_rejects_bad_hooks_and_refs() -> None:
    with pytest.raises(ValueError, match="fail_fast=True"):
        Map(fail_fast=False)

    cancelled_siblings = 0

    async def unit_work(i: int) -> int:
        nonlocal cancelled_siblings
        if i == 0:
            await asyncio.sleep(0.01)
            raise RuntimeError("boom")
        try:
            await asyncio.sleep(1.0)
            return i
        except asyncio.CancelledError:
            cancelled_siblings += 1
            raise

    wf_ff = Workflow(
        "a06-ff",
        [Node("m", unit_work, input_mapping=InvocationInput, map=Map(max_parallelism=3))],
        [],
    )
    t0 = time.perf_counter()
    with pytest.raises(RuntimeError, match="boom"):
        asyncio.run(Runtime().run(wf_ff, [0, 1, 2]))
    assert (time.perf_counter() - t0) < 0.3
    assert cancelled_siblings >= 1

    # Async callable object rejected as pure hook
    class AsyncCallableObj:
        async def __call__(self, v: Any) -> bool:
            return True

    with pytest.raises(CompileError, match="synchronous pure"):
        compile_workflow(
            Workflow("w", [Node("a", lambda x: x), Node("b", lambda x: x)], [Edge("a", "b", condition=AsyncCallableObj())])
        )

    # Disallowed Ref domains in input_mapping / output_binding rejected at compile time
    with pytest.raises(CompileError, match="cannot reference Result"):
        compile_workflow(Workflow("w", [Node("a", lambda x: x, input_mapping=Result)], []))
    with pytest.raises(CompileError, match="cannot reference Incoming"):
        compile_workflow(Workflow("w", [Node("a", lambda x: x, output_binding={"k": Incoming["x"]})], []))
