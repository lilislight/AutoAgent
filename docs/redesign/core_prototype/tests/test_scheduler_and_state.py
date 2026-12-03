"""Tests for scheduler, conditional joins, loops, context conflicts, commit faults, and P2/P6 semantics."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from core import (
    CommitFailedError,
    CommitRecord,
    Context,
    ContextConflictError,
    Edge,
    InMemoryCommitStore,
    InvocationInput,
    MappingView,
    Node,
    Operator,
    OutputView,
    Result,
    Runtime,
    Workflow,
    WorkflowDeadlockError,
    WorkflowError,
)


def test_parallel_context_disjoint_succeeds_and_same_key_conflicts() -> None:
    async def branch_a(x: int) -> int:
        await asyncio.sleep(0.01)
        return x + 1

    async def branch_b(x: int) -> int:
        await asyncio.sleep(0.01)
        return x + 2

    def join_fn(v: MappingView) -> int:
        return v.incoming["a->join"] + v.incoming["b->join"]

    # Disjoint keys: k_a and k_b -> both succeed
    wf_disjoint = Workflow(
        id="ctx-disjoint",
        nodes=[
            Node("start", lambda x: x, input_mapping=InvocationInput),
            Node("a", branch_a, output_binding={"k_a": Result}),
            Node("b", branch_b, output_binding={"k_b": Result}),
            Node("join", lambda x: x, input_mapping=join_fn),
        ],
        edges=[Edge("start", "a"), Edge("start", "b"), Edge("a", "join"), Edge("b", "join")],
    )
    rt = Runtime()
    res = asyncio.run(rt.run(wf_disjoint, 10))
    assert res.output == 23
    assert res.context["k_a"] == 11
    assert res.context["k_b"] == 12

    # Same key: both write "shared" -> ContextConflictError
    wf_conflict = Workflow(
        id="ctx-conflict",
        nodes=[
            Node("start", lambda x: x, input_mapping=InvocationInput),
            Node("a", branch_a, output_binding={"shared": Result}),
            Node("b", branch_b, output_binding={"shared": Result}),
            Node("join", lambda x: x, input_mapping=join_fn),
        ],
        edges=[Edge("start", "a"), Edge("start", "b"), Edge("a", "join"), Edge("b", "join")],
    )
    with pytest.raises(ContextConflictError, match="shared"):
        asyncio.run(rt.run(wf_conflict, 10))


def test_commit_failure_does_not_publish_state_or_schedule_downstream() -> None:
    downstream_ran = False

    def step1(x: int) -> int:
        return x * 2

    def step2(x: int) -> int:
        nonlocal downstream_ran
        downstream_ran = True
        return x + 1

    store = InMemoryCommitStore(fail_predicate=lambda rec: rec.kind == "P6" and rec.node_id == "s1")
    wf = Workflow(
        id="commit-fail",
        nodes=[
            Node("s1", step1, input_mapping=InvocationInput, output_binding={"val": Result}),
            Node("s2", step2),
        ],
        edges=[Edge("s1", "s2")],
    )
    rt = Runtime(store=store)
    with pytest.raises(CommitFailedError):
        asyncio.run(rt.run(wf, 5, invocation_id="inv-cf"))

    assert not downstream_ran
    committed = store.state("inv-cf")
    assert committed is not None
    assert "val" not in committed.context


def test_p2_ack_then_finalize_failure_does_not_rerun_operator() -> None:
    op_calls = 0

    def expensive_op(x: int) -> int:
        nonlocal op_calls
        op_calls += 1
        return x + 100

    store = InMemoryCommitStore(fail_predicate=lambda rec: rec.kind == "P6" and rec.node_id == "work")
    wf = Workflow(
        id="p2-then-p6-fail",
        nodes=[Node("work", expensive_op, input_mapping=InvocationInput, output_binding={"ans": Result})],
        edges=[],
    )
    rt = Runtime(store=store)
    with pytest.raises(CommitFailedError):
        asyncio.run(rt.run(wf, 7, invocation_id="inv-p2"))

    assert op_calls == 1
    committed = store.state("inv-p2")
    assert committed is not None
    # P2 already recorded the completed unit result before P6 failed
    assert any(
        u.status == "completed" and u.result == 107
        for occ in committed.active_occurrences.values()
        for u in occ.units.values()
    )
    assert "ans" not in committed.context


def test_independent_p2_vs_merged_p2_p6_commit_counts() -> None:
    def inc(x: int) -> int:
        return x + 1

    wf_default = Workflow(
        id="default-p2",
        nodes=[
            Node("n1", inc, input_mapping=InvocationInput, replay_safe=True),
            Node("n2", inc, replay_safe=True),
        ],
        edges=[Edge("n1", "n2")],
    )
    wf_merged = Workflow(
        id="merged-p2-p6",
        nodes=[
            Node("n1", inc, input_mapping=InvocationInput, replay_safe=True, merge_p2_p6=True),
            Node("n2", inc, replay_safe=True, merge_p2_p6=True),
        ],
        edges=[Edge("n1", "n2")],
    )

    s_def = InMemoryCommitStore()
    s_mrg = InMemoryCommitStore()
    r_def = asyncio.run(Runtime(store=s_def).run(wf_default, 1))
    r_mrg = asyncio.run(Runtime(store=s_mrg).run(wf_merged, 1))
    assert r_def.output == r_mrg.output == 3
    # Default: P0 + 2*(P1+P2+P6) + P8 = 8 commits
    # Merged:  P0 + 2*(P1+P2+P6_merged) + P8 = 6 commits
    assert r_def.commit_count == 8
    assert r_mrg.commit_count == 6
    assert [c.kind for c in s_def.commits] == ["P0", "P1", "P2", "P6", "P1", "P2", "P6", "P8"]
    assert [c.kind for c in s_mrg.commits] == ["P0", "P1", "P2+P6", "P1", "P2+P6", "P8"]


def test_deadlock_when_no_branch_selected_and_error_edge_routing() -> None:
    def passthrough(x: int) -> int:
        return x

    # Neither branch selected -> no exit reached -> WorkflowDeadlockError
    wf_dead = Workflow(
        id="dead-branch",
        nodes=[Node("a", passthrough, input_mapping=InvocationInput), Node("b", passthrough)],
        edges=[Edge("a", "b", condition=lambda v: False)],
    )
    with pytest.raises(WorkflowDeadlockError):
        asyncio.run(Runtime().run(wf_dead, 1))

    # Error edge routes failure to recovery node
    def boom(x: int) -> int:
        raise ValueError("bad input")

    def recover(err: dict[str, Any]) -> str:
        return f"recovered:{err['error_type']}"

    wf_err = Workflow(
        id="err-route",
        output_node="recover",
        nodes=[
            Node("a", boom, input_mapping=InvocationInput),
            Node("ok", passthrough),
            Node("recover", recover),
        ],
        edges=[
            Edge("a", "ok", on="complete"),
            Edge("a", "recover", on="error"),
        ],
    )
    res = asyncio.run(Runtime().run(wf_err, 1))
    assert res.output == "recovered:ValueError"


def test_loop_hot_state_pruning_and_iteration_limit() -> None:
    def tick(n: int) -> int:
        return n + 1

    wf_loop = Workflow(
        id="fixed-loop",
        entry="step",
        output_node="done",
        max_loop_iterations=50,
        initial_context={"count": 0},
        nodes=[
            Node("step", tick, input_mapping=Context.count, output_binding={"count": Result}),
            Node("done", lambda x: x),
        ],
        edges=[
            Edge("step", "step", condition=lambda v: v.result < 20),
            Edge("step", "done", condition=lambda v: v.result >= 20),
        ],
    )
    res = asyncio.run(Runtime(trace_mode="off").run(wf_loop))
    assert res.output == 20
    assert len(res.state.active_occurrences) == 0

    # Exceeding max_loop_iterations raises WorkflowError
    wf_cap = Workflow(
        id="cap-loop",
        entry="step",
        output_node="done",
        max_loop_iterations=5,
        initial_context={"count": 0},
        nodes=[
            Node("step", tick, input_mapping=Context.count, output_binding={"count": Result}),
            Node("done", lambda x: x),
        ],
        edges=[
            Edge("step", "step", condition=lambda v: v.result < 20),
            Edge("step", "done", condition=lambda v: v.result >= 20),
        ],
    )
    with pytest.raises(WorkflowError, match="max_loop_iterations"):
        asyncio.run(Runtime().run(wf_cap))
