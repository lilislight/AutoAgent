"""E01 Experiment: Independent OutputBinding vs Edge Condition failure semantics (ADR-005).

Compares:
1. Prototype 01.1 baseline (actual core.Runtime): Condition failure rolls back OutputBinding;
   parallel same-key updates raise ContextConflictError.
2. ADR-005 Candidate mechanism (standalone experiment engine):
   - OutputBinding failure: atomic rollback (no partial context change), enters Node error handling, no Operator retry.
   - OutputBinding success + Condition failure: single atomic commit persists Context update AND records
     Node routing error; NO partial normal downstream activation; error handler reads UPDATED Context; Operator runs once.
   - Parallel same-key read-modify-write under serialized latest-Context finalize: both succeed, no lost updates
     even under artificial delayed CommitStore ACK.
   - CommitStore ACK failure: candidate Context is NOT published and Operator is NOT re-run.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from core import (
    CommitFailedError,
    Context,
    ContextConflictError,
    Edge,
    FrozenMap,
    InvocationInput,
    Node,
    OutputView,
    Result,
    Runtime,
    Workflow,
    freeze,
)


# ---------------------------------------------------------------------------
# 1. Prototype 01.1 Baseline Counterexamples (unchanged core.Runtime)
# ---------------------------------------------------------------------------


async def run_prototype_01_1_counterexamples() -> dict[str, Any]:
    """Demonstrate current Prototype 01.1 behavior that contradicts ADR-005."""
    op_calls = 0

    def work(x: int) -> int:
        nonlocal op_calls
        op_calls += 1
        return x + 10

    def bad_cond(v: Any) -> bool:
        raise ValueError("condition exploded")

    wf_cond_fail = Workflow(
        id="proto-cond-fail",
        initial_context={"count": 0, "history": []},
        nodes=[
            Node(
                "n1",
                work,
                input_mapping=InvocationInput,
                output_binding=lambda v: {
                    "count": v.context["count"] + 1,
                    "history": [*v.context["history"], v.result],
                },
            ),
            Node("ok", lambda x: x),
            Node("err", lambda e: {"err": e["error_type"], "ctx_count": -1}),
        ],
        edges=[
            Edge("n1", "ok", condition=bad_cond),
            Edge("n1", "err", on="error"),
        ],
    )
    rt = Runtime()
    res = await rt.run(wf_cond_fail, 5)
    # In Prototype 01.1, Condition ran inside _t_p6 before commit -> Binding was rolled back!
    cond_fail_ctx_preserved = res.context["count"] == 1

    # Parallel same-key increment in Prototype 01.1 raises ContextConflictError
    async def inc_branch(x: int) -> int:
        await asyncio.sleep(0.01)
        return x

    wf_par = Workflow(
        id="proto-par-same-key",
        initial_context={"count": 0},
        nodes=[
            Node("s", lambda x: x, input_mapping=InvocationInput),
            Node("a", inc_branch, output_binding=lambda v: {"count": v.context["count"] + 1}),
            Node("b", inc_branch, output_binding=lambda v: {"count": v.context["count"] + 1}),
            Node("j", lambda x: x, input_mapping=lambda v: v.context["count"]),
        ],
        edges=[Edge("s", "a"), Edge("s", "b"), Edge("a", "j"), Edge("b", "j")],
    )
    par_conflict_raised = False
    try:
        await rt.run(wf_par, 1)
    except ContextConflictError:
        par_conflict_raised = True

    return {
        "proto_cond_fail_op_calls": op_calls,
        "proto_cond_fail_ctx_count": res.context["count"],
        "proto_cond_fail_ctx_preserved": cond_fail_ctx_preserved,
        "proto_parallel_same_key_conflict_raised": par_conflict_raised,
    }


# ---------------------------------------------------------------------------
# 2. ADR-005 Candidate Mechanism (Standalone, does not modify core/)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CandidateState:
    sequence: int = 0
    context: FrozenMap = field(default_factory=lambda: FrozenMap({}))
    node_status: FrozenMap = field(default_factory=lambda: FrozenMap({}))
    activated_edges: tuple[str, ...] = ()


class DelayedFaultyCommitStore:
    def __init__(self, *, ack_delay_s: float = 0.0, fail_on_seq: int | None = None) -> None:
        self.ack_delay_s = ack_delay_s
        self.fail_on_seq = fail_on_seq
        self.committed: CandidateState = CandidateState()
        self.commit_count = 0

    async def commit(self, expected_seq: int, candidate: CandidateState) -> None:
        if self.ack_delay_s > 0:
            await asyncio.sleep(self.ack_delay_s)
        if self.committed.sequence != expected_seq:
            raise CommitFailedError(f"Sequence mismatch: {expected_seq} != {self.committed.sequence}")
        if self.fail_on_seq is not None and candidate.sequence == self.fail_on_seq:
            raise CommitFailedError(f"Injected ACK failure at seq={candidate.sequence}")
        self.committed = candidate
        self.commit_count += 1


class IndependentFinalizeEngine:
    """Minimal mechanism testbed for ADR-005 independent OutputBinding & Condition semantics."""

    def __init__(self, initial_context: Mapping[str, Any], store: DelayedFaultyCommitStore) -> None:
        self.store = store
        self.state = CandidateState(sequence=0, context=FrozenMap(initial_context))
        self.store.committed = self.state
        self._finalize_lock = asyncio.Lock()

    async def finalize_node(
        self,
        *,
        node_id: str,
        operator_fn: Callable[[], Any],
        output_binding: Callable[[FrozenMap, Any], Mapping[str, Any]] | None,
        outgoing_conditions: list[tuple[str, Callable[[FrozenMap, Any], bool]]],
        error_handler: Callable[[FrozenMap, Exception], Any] | None = None,
    ) -> dict[str, Any]:
        # Step 1: Execute business Operator outside finalize lock
        result = operator_fn()
        if asyncio.iscoroutine(result):
            result = await result
        frozen_result = freeze(result)

        # Step 2: Serialized finalize (latest Context read -> Binding -> Condition -> single atomic commit)
        async with self._finalize_lock:
            latest_ctx = self.state.context
            next_ctx = latest_ctx
            binding_succeeded = False
            routing_error: Exception | None = None
            selected_edges: list[str] = []

            # 2a. OutputBinding (all-or-nothing; failure does NOT retry Operator and leaves Context untouched)
            try:
                if output_binding is not None:
                    raw_updates = output_binding(latest_ctx, frozen_result)
                    if not isinstance(raw_updates, Mapping):
                        raise TypeError("OutputBinding must return a Mapping.")
                    # Validate & freeze ALL updates before building candidate Context (atomic all-or-nothing)
                    validated_updates = {k: freeze(v) for k, v in raw_updates.items()}
                    next_ctx = latest_ctx.with_updates(validated_updates)
                binding_succeeded = True
            except Exception as exc:
                # Commit node failure without changing Context
                cand = replace(
                    self.state,
                    sequence=self.state.sequence + 1,
                    node_status=self.state.node_status.with_updates({node_id: f"failed:binding:{type(exc).__name__}"}),
                )
                await self.store.commit(self.state.sequence, cand)
                self.state = cand
                err_out = error_handler(self.state.context, exc) if error_handler else None
                return {
                    "status": "binding_failed",
                    "error": exc,
                    "error_handler_output": err_out,
                    "selected_edges": [],
                }

            # 2b. Edge Conditions read post-binding Context; failure MUST NOT roll back OutputBinding!
            # Also normal activations MUST NOT be partially published!
            try:
                temp_selected: list[str] = []
                for edge_id, cond in outgoing_conditions:
                    if bool(cond(next_ctx, frozen_result)):
                        temp_selected.append(edge_id)
                selected_edges = temp_selected
            except Exception as exc:
                routing_error = exc
                selected_edges = []  # Zero partial normal downstream activations

            # 2c. Single atomic commit: persists post-binding Context AND either normal edges OR routing error!
            node_st = f"failed:condition:{type(routing_error).__name__}" if routing_error else "completed"
            cand = replace(
                self.state,
                sequence=self.state.sequence + 1,
                context=next_ctx,  # Preserved even when routing_error is not None!
                node_status=self.state.node_status.with_updates({node_id: node_st}),
                activated_edges=(*self.state.activated_edges, *selected_edges),
            )
            await self.store.commit(self.state.sequence, cand)
            self.state = cand

            if routing_error is not None:
                # Error handler reads the ALREADY-UPDATED post-binding Context
                err_out = error_handler(self.state.context, routing_error) if error_handler else None
                return {
                    "status": "condition_failed_binding_preserved",
                    "binding_succeeded": binding_succeeded,
                    "error": routing_error,
                    "error_handler_output": err_out,
                    "selected_edges": [],
                }

            return {
                "status": "completed",
                "binding_succeeded": binding_succeeded,
                "selected_edges": selected_edges,
            }


async def run_e01_suite() -> dict[str, Any]:
    proto = await run_prototype_01_1_counterexamples()

    # Case 1: Binding succeeds, Condition fails (2nd edge throws after 1st edge returned True -> no partial activation)
    calls_1 = 0

    def op1() -> int:
        nonlocal calls_1
        calls_1 += 1
        return 42

    store1 = DelayedFaultyCommitStore()
    eng1 = IndependentFinalizeEngine({"count": 0, "history": []}, store1)
    r1 = await eng1.finalize_node(
        node_id="n1",
        operator_fn=op1,
        output_binding=lambda ctx, res: {"count": ctx["count"] + 1, "history": [*ctx["history"], res]},
        outgoing_conditions=[
            ("n1->ok1", lambda ctx, res: True),
            ("n1->ok2", lambda ctx, res: (_ for _ in ()).throw(ValueError("cond boom"))),
        ],
        error_handler=lambda ctx, err: {"seen_count": ctx["count"], "seen_history": list(ctx["history"]), "err": type(err).__name__},
    )

    # Case 2: Binding throws mid-way -> atomic rollback, Context unchanged, Operator called once
    calls_2 = 0

    def op2() -> int:
        nonlocal calls_2
        calls_2 += 1
        return 99

    def bad_binding(ctx: FrozenMap, res: Any) -> dict[str, Any]:
        # Includes a valid key and an invalid non-durable value -> must not leave partial update
        return {"count": ctx["count"] + 1, "bad": object()}

    store2 = DelayedFaultyCommitStore()
    eng2 = IndependentFinalizeEngine({"count": 0}, store2)
    r2 = await eng2.finalize_node(
        node_id="n2",
        operator_fn=op2,
        output_binding=bad_binding,
        outgoing_conditions=[("n2->ok", lambda ctx, res: True)],
        error_handler=lambda ctx, err: {"seen_count": ctx["count"], "err": type(err).__name__},
    )

    # Case 3: Two parallel Nodes read-modify-write SAME key under artificial delayed ACK -> both succeed, no lost update
    store3 = DelayedFaultyCommitStore(ack_delay_s=0.02)
    eng3 = IndependentFinalizeEngine({"count": 0, "log": []}, store3)
    res_a, res_b = await asyncio.gather(
        eng3.finalize_node(
            node_id="a",
            operator_fn=lambda: "A",
            output_binding=lambda ctx, res: {"count": ctx["count"] + 1, "log": [*ctx["log"], res]},
            outgoing_conditions=[("a->j", lambda ctx, res: True)],
        ),
        eng3.finalize_node(
            node_id="b",
            operator_fn=lambda: "B",
            output_binding=lambda ctx, res: {"count": ctx["count"] + 1, "log": [*ctx["log"], res]},
            outgoing_conditions=[("b->j", lambda ctx, res: True)],
        ),
    )

    # Case 4: CommitStore ACK fails -> candidate Context NOT published, Operator NOT re-run
    calls_4 = 0

    def op4() -> int:
        nonlocal calls_4
        calls_4 += 1
        return 7

    store4 = DelayedFaultyCommitStore(fail_on_seq=1)
    eng4 = IndependentFinalizeEngine({"count": 0}, store4)
    ack_failed = False
    try:
        await eng4.finalize_node(
            node_id="n4",
            operator_fn=op4,
            output_binding=lambda ctx, res: {"count": 1},
            outgoing_conditions=[("n4->ok", lambda ctx, res: True)],
        )
    except CommitFailedError:
        ack_failed = True

    return {
        "baseline_prototype_01_1": proto,
        "candidate_case1_cond_fail": {
            "status": r1["status"],
            "op_calls": calls_1,
            "commits": store1.commit_count,
            "final_count": eng1.state.context["count"],
            "final_history": list(eng1.state.context["history"]),
            "activated_edges": list(eng1.state.activated_edges),
            "error_handler_output": r1["error_handler_output"],
        },
        "candidate_case2_binding_fail": {
            "status": r2["status"],
            "op_calls": calls_2,
            "final_count": eng2.state.context["count"],
            "error_handler_output": r2["error_handler_output"],
        },
        "candidate_case3_parallel_same_key_delayed_ack": {
            "status_a": res_a["status"],
            "status_b": res_b["status"],
            "final_count": eng3.state.context["count"],
            "final_log": sorted(eng3.state.context["log"]),
            "commits": store3.commit_count,
        },
        "candidate_case4_ack_fail": {
            "ack_failed": ack_failed,
            "op_calls": calls_4,
            "published_count": eng4.state.context["count"],
            "store_count": store4.committed.context["count"],
        },
    }


if __name__ == "__main__":
    import json
    print(json.dumps(asyncio.run(run_e01_suite()), indent=2))
