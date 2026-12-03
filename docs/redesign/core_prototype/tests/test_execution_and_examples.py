"""Tests for Map, Stream, Retry, Timeout, Resolver, Fencing, Resources, and Examples A/B/C."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import time
from typing import Any

import pytest

from core import (
    AggregationView,
    AttemptOutcome,
    ExecutableRef,
    InvocationInput,
    Map,
    Node,
    Operator,
    OperatorContract,
    ResolveInfo,
    ResolverError,
    ResourceError,
    RetryPolicy,
    Runtime,
    Stream,
    StreamMeta,
    TimeoutPolicy,
    UnknownOutcomeError,
    ValueContract,
    Workflow,
    WorkflowError,
    get_resource,
)
from examples.map_stream_resolver import run_example_b
from examples.mock_react import ToolCall, build_mock_react_workflow
from examples.resource_isolation import run_example_c


def test_example_a_mock_react_and_edge_cases() -> None:
    # Standard >= 3 rounds (A only, B only, A+B out-of-order, then Finish)
    wf, log = build_mock_react_workflow()
    res = asyncio.run(Runtime().run(wf, "test prompt"))
    assert res.status == "completed"
    assert res.output["rounds_completed"] == 3
    events = log["events"]
    # Verify Round 3 (r2) ran B before A and complete_round waited for both
    idx_b = events.index("tool_b:c3b")
    idx_a = events.index("tool_a:c3a")
    idx_join = events.index("complete_round:r2:n=3")
    assert idx_b < idx_a < idx_join

    # First round with no tool calls -> direct to finish
    wf_no_tools, log2 = build_mock_react_workflow(scripted_rounds=[[]])
    res2 = asyncio.run(Runtime().run(wf_no_tools, "quick"))
    assert res2.output["rounds_completed"] == 0
    assert "complete_round:r0:n=0" not in log2["events"]
    assert log2["events"][-1] == "finish"

    # Loop cap exceeded
    wf_cap, _ = build_mock_react_workflow(
        scripted_rounds=[[ToolCall(call_id="x", kind="A", arg="1")]] * 5,
        max_loop_iterations=2,
    )
    with pytest.raises(WorkflowError, match="max_loop_iterations"):
        asyncio.run(Runtime().run(wf_cap, "loop"))


def test_example_b_map_stream_resolver_and_fencing() -> None:
    data = asyncio.run(run_example_b())
    res = data["result"]
    assert res.status == "completed"
    by_item = {s.item: s for s in res.output}
    assert by_item["A"].operator_version == "1" and by_item["A"].attempt_no == 1
    assert by_item["C"].operator_version == "1" and by_item["C"].attempt_no == 1
    assert by_item["B"].operator_version == "2" and by_item["B"].attempt_no == 2
    assert by_item["B"].text == "B:v2-chunk0|v2-ok"
    assert data["call_counts"] == {"v1:A": 1, "v1:B": 1, "v1:C": 1, "v2:B": 1}
    assert "v1:B" in data["closed_generators"]
    assert data["stale_chunk_accepted"] is False
    assert data["stale_result_accepted"] is False


def test_example_c_concurrent_resource_isolation_and_guards() -> None:
    data = asyncio.run(run_example_c())
    alice = data["alice"]
    bob = data["bob"]
    assert alice.output["tenant"] == "alice"
    assert bob.output["tenant"] == "bob"
    assert all(r["tenant"] == "alice" and r["item"].startswith("alice:") for r in alice.output["records"])
    assert all(r["tenant"] == "bob" and r["item"].startswith("bob:") for r in bob.output["records"])
    assert alice.output["history"] == ["start:alice", "done:alice:3"]
    assert bob.output["history"] == ["start:bob", "done:bob:2"]
    # Unit 0 retried once, but idempotency key deduplicated DB write
    assert len(data["alice_db"].written_keys) == 3 and data["alice_db"].write_attempts == 4
    assert len(data["bob_db"].written_keys) == 2 and data["bob_db"].write_attempts == 3
    assert data["shared_pool"].checkouts == 2

    # Scope must be cleaned up after exit
    with pytest.raises(ResourceError, match="only available inside"):
        get_resource("session")

    # Missing resource raises clear ResourceError
    wf_missing = Workflow("miss", [Node("n", lambda: get_resource("missing_db"))], [])
    with pytest.raises(ResourceError, match="missing_db"):
        asyncio.run(Runtime().run(wf_missing))

    # Returning a raw non-durable resource object cannot enter committed state
    class FakeConn:
        pass

    wf_leak = Workflow("leak", [Node("n", lambda: get_resource("conn"))], [])
    with pytest.raises(TypeError, match="Unsupported durable value"):
        asyncio.run(Runtime().run(wf_leak, resources={"conn": FakeConn()}))


def test_resolver_incompatible_contract_timeout_and_retry_exhaustion() -> None:
    expected = OperatorContract(
        input=ValueContract.from_annotation(int),
        output=ValueContract.from_annotation(int),
    )

    def bad_op(x: int) -> str:
        return str(x)

    class BadContractResolver:
        def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            return Operator(bad_op, id="bad", version="1")

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf = Workflow(
        "res-bad",
        [Node("n", ExecutableRef("r", expected_contract=expected), input_mapping=InvocationInput)],
        [],
    )
    with pytest.raises(ResolverError, match="violates expected contract"):
        asyncio.run(Runtime(resolver=BadContractResolver()).run(wf, 1))

    class SlowResolver:
        async def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
            await asyncio.sleep(0.2)
            return Operator(lambda x: x, id="ok", version="1")

        def observe(self, outcome: AttemptOutcome) -> None:
            pass

    wf_slow = Workflow(
        "res-slow",
        [
            Node(
                "n",
                ExecutableRef("r", expected_contract=expected, resolver_timeout_seconds=0.02, max_resolve_retries=1),
                input_mapping=InvocationInput,
            )
        ],
        [],
    )
    with pytest.raises(ResolverError, match="timed out"):
        asyncio.run(Runtime(resolver=SlowResolver()).run(wf_slow, 1))


def test_unknown_timeout_forbids_auto_retry_and_sync_timeout_enforced() -> None:
    calls = 0

    def slow_sync(x: int) -> int:
        nonlocal calls
        calls += 1
        time.sleep(0.15)
        return x

    # replay_safe=False + timeout -> UnknownOutcomeError, NO auto-retry even though max_attempts=3
    wf = Workflow(
        "unknown-timeout",
        [
            Node(
                "n",
                slow_sync,
                input_mapping=InvocationInput,
                timeout=TimeoutPolicy(seconds=0.03),
                retry=RetryPolicy(max_attempts=3),
                replay_safe=False,
            )
        ],
        [],
    )
    with pytest.raises(UnknownOutcomeError, match="replay_safe=False"):
        asyncio.run(Runtime().run(wf, 1))
    assert calls == 1


def test_stream_retry_after_emit_false_and_empty_map_and_bounded_parallelism() -> None:
    # 1. Stream retry_after_emit=False prevents retry after emitting a chunk
    attempts = 0

    class ListReducer:
        def initial(self) -> list[str]:
            return []

        def add(self, state: list[str], chunk: str) -> list[str]:
            return [*state, chunk]

        def finish(self, state: list[str], meta: StreamMeta) -> list[str]:
            return state

    async def fail_after_chunk(x: str) -> AsyncIterator[str]:
        nonlocal attempts
        attempts += 1
        yield "c0"
        raise RuntimeError("mid-stream fail")

    wf_stream = Workflow(
        "no-retry-after-emit",
        [
            Node(
                "s",
                fail_after_chunk,
                input_mapping=InvocationInput,
                stream=Stream(reducer=ListReducer(), retry_after_emit=False),
                retry=RetryPolicy(max_attempts=3),
                replay_safe=True,
            )
        ],
        [],
    )
    with pytest.raises(RuntimeError, match="mid-stream fail"):
        asyncio.run(Runtime().run(wf_stream, "hi"))
    assert attempts == 1

    # 2. Empty Map is valid and invokes aggregator
    wf_empty_map = Workflow(
        "empty-map",
        [
            Node(
                "m",
                lambda x: x * 2,
                input_mapping=InvocationInput,
                map=Map(max_parallelism=4, aggregate=lambda v: {"count": len(v.outputs)}),
            )
        ],
        [],
    )
    res_empty = asyncio.run(Runtime().run(wf_empty_map, []))
    assert res_empty.output == {"count": 0}

    # 3. Map max_parallelism strictly bounded & backoff does not hold slot
    active = 0
    peak = 0
    retried_zero = False

    async def bounded_op(i: int) -> int:
        nonlocal active, peak, retried_zero
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0.01)
            if i == 0 and not retried_zero:
                retried_zero = True
                raise RuntimeError("transient")
            return i * 10
        finally:
            active -= 1

    wf_par = Workflow(
        "bounded-map",
        [
            Node(
                "m",
                bounded_op,
                input_mapping=InvocationInput,
                map=Map(max_parallelism=2),
                retry=RetryPolicy(max_attempts=2, backoff_seconds=0.03),
                replay_safe=True,
            )
        ],
        [],
    )
    res_par = asyncio.run(Runtime().run(wf_par, list(range(6))))
    assert res_par.output == [0, 10, 20, 30, 40, 50]
    assert peak <= 2
