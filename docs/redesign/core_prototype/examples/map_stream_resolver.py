"""Example B: Map + Stream + Retry + Dynamic ExecutableResolver + Fencing.

Units: ["A", "B", "C"]
- A and C succeed on V1 (1 call each, never retried).
- B runs V1 -> emits partial chunks -> times out -> dynamically resolves to V2
  using ResolveInfo.previous_attempts -> succeeds from scratch on V2.
- Controlled stale V1 late chunk and late result are injected against FencingGate
  and verified to be rejected.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from pydantic import BaseModel

from core import (
    AttemptOutcome,
    ExecutableRef,
    FencingGate,
    InvocationInput,
    Map,
    Node,
    Operator,
    OperatorContract,
    ResolveInfo,
    RetryPolicy,
    Runtime,
    Stream,
    StreamMeta,
    TimeoutPolicy,
    ValueContract,
    Workflow,
)


class StreamSummary(BaseModel):
    item: str
    text: str
    operator_id: str
    operator_version: str
    attempt_no: int
    chunk_count: int


class TextConcatReducer:
    def initial(self) -> list[str]:
        return []

    def add(self, state: list[str], chunk: str) -> list[str]:
        return [*state, chunk]

    def finish(self, state: list[str], meta: StreamMeta) -> StreamSummary:
        # Infer item prefix from chunks for clarity
        joined = "".join(state)
        item = joined.split(":", 1)[0] if ":" in joined else "unknown"
        return StreamSummary(
            item=item,
            text=joined,
            operator_id=meta.operator_id,
            operator_version=meta.operator_version,
            attempt_no=meta.attempt_no,
            chunk_count=meta.chunk_count,
        )


class FallbackStreamResolver:
    """Routes attempt 1 -> V1; on timeout/failure in previous_attempts routes -> V2."""

    def __init__(self, v1: Operator, v2: Operator) -> None:
        self.v1 = v1
        self.v2 = v2
        self.resolve_calls: list[ResolveInfo] = []
        self.observed: list[AttemptOutcome] = []

    def resolve(self, ref: ExecutableRef, info: ResolveInfo) -> Operator:
        self.resolve_calls.append(info)
        if any(a.operator_version == "1" for a in info.previous_attempts):
            return self.v2
        return self.v1

    def observe(self, outcome: AttemptOutcome) -> None:
        self.observed.append(outcome)


async def run_example_b() -> dict[str, Any]:
    call_counts: dict[str, int] = {"v1:A": 0, "v1:B": 0, "v1:C": 0, "v2:B": 0}
    closed_generators: list[str] = []

    async def op_v1(item: str) -> AsyncIterator[str]:
        call_counts[f"v1:{item}"] = call_counts.get(f"v1:{item}", 0) + 1
        try:
            yield f"{item}:v1-chunk0|"
            if item == "B":
                # Emit one partial chunk, then stall past timeout
                await asyncio.sleep(0.25)
                yield f"{item}:v1-never-reached|"
            else:
                await asyncio.sleep(0.005)
                yield "ok"
        finally:
            closed_generators.append(f"v1:{item}")

    b_gates: list[tuple[str, FencingGate]] = []
    mid_exec_stale: list[tuple[bool, bool]] = []

    async def op_v2(item: str) -> AsyncIterator[str]:
        call_counts[f"v2:{item}"] = call_counts.get(f"v2:{item}", 0) + 1
        try:
            yield f"{item}:v2-chunk0|"
            # Inject stale V1 late chunk & late result mid-execution while V2 is active
            if item == "B" and b_gates:
                v1_tok, v1_gate = b_gates[0]
                mid_exec_stale.append((v1_gate.accept_chunk(v1_tok), v1_gate.accept_result(v1_tok)))
            await asyncio.sleep(0.005)
            yield "v2-ok"
        finally:
            closed_generators.append(f"v2:{item}")

    expected_contract = OperatorContract(
        input=ValueContract.from_annotation(str),
        output=ValueContract.from_annotation(StreamSummary),
        stream_chunk=ValueContract.from_annotation(str),
    )
    v1_op = Operator(op_v1, id="stream_worker", version="1", contract=expected_contract)
    v2_op = Operator(op_v2, id="stream_worker", version="2", contract=expected_contract)
    resolver = FallbackStreamResolver(v1_op, v2_op)

    wf = Workflow(
        id="map-stream-resolver",
        nodes=[
            Node(
                id="process",
                executable=ExecutableRef(ref_id="stream_worker_ref", expected_contract=expected_contract),
                input_mapping=InvocationInput,
                map=Map(max_parallelism=3),
                stream=Stream(reducer=TextConcatReducer(), retry_after_emit=True),
                timeout=TimeoutPolicy(seconds=0.05),
                retry=RetryPolicy(max_attempts=2, backoff_seconds=0.01),
                replay_safe=True,
            )
        ],
        edges=[],
    )


    def _on_gate(unit_id: str, token: str, gate: FencingGate) -> None:
        if unit_id == "u1":  # item "B"
            b_gates.append((token, gate))

    rt = Runtime(resolver=resolver)
    res = await rt.run(wf, ["A", "B", "C"], on_fencing_gate=_on_gate)

    # Inject controlled stale V1 late chunk & late result using B's attempt-1 token
    assert len(b_gates) == 2, f"Expected 2 attempts for unit B, got {len(b_gates)}"
    v1_token, gate = b_gates[0]
    stale_chunk_accepted = gate.accept_chunk(v1_token)
    stale_result_accepted = gate.accept_result(v1_token)

    return {
        "result": res,
        "call_counts": call_counts,
        "closed_generators": closed_generators,
        "resolver": resolver,
        "stale_chunk_accepted": stale_chunk_accepted,
        "stale_result_accepted": stale_result_accepted,
        "mid_exec_stale": mid_exec_stale,
    }


async def main() -> None:
    data = await run_example_b()
    res = data["result"]
    print("Status:", res.status)
    for s in res.output:
        print(f"  item={s.item} ver={s.operator_version} attempt={s.attempt_no} chunks={s.chunk_count} text={s.text!r}")
    print("Call counts:", data["call_counts"])
    print("Closed generators:", data["closed_generators"])
    print("Stale V1 chunk accepted:", data["stale_chunk_accepted"])
    print("Stale V1 result accepted:", data["stale_result_accepted"])


if __name__ == "__main__":
    asyncio.run(main())
