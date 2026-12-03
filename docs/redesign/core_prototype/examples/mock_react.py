"""Example A: Mock ReAct Agent Workflow (Stream + Conditional Join + Map + Loop).

Topology:
  start -> llm (Stream)
  llm -> map_tool_a (when A calls exist)
  llm -> map_tool_b (when B calls exist)
  llm -> finish (when no tool calls)
  map_tool_a -> complete_round
  map_tool_b -> complete_round
  complete_round -> llm (loop backedge)

Demonstrates >= 3 tool rounds:
  Round 1: Tool A only
  Round 2: Tool B only
  Round 3: Tool A + Tool B (deliberately out-of-order: B finishes faster than A)
  Round 4: No tool calls -> finish
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from pydantic import BaseModel

from core import (
    ConditionView,
    Context,
    Edge,
    Incoming,
    InvocationInput,
    Map,
    MappingView,
    Node,
    Operator,
    OutputView,
    Result,
    Runtime,
    Stream,
    StreamMeta,
    Workflow,
)


class ToolCall(BaseModel):
    call_id: str
    kind: str  # "A" or "B"
    arg: str


class ToolResult(BaseModel):
    call_id: str
    kind: str
    output: str


class LLMChunk(BaseModel):
    text: str = ""
    tool_calls: list[ToolCall] = []


class LLMResponse(BaseModel):
    text: str
    tool_calls: list[ToolCall]
    attempt_no: int
    chunk_count: int


class LLMStreamReducer:
    def initial(self) -> dict[str, Any]:
        return {"parts": [], "tool_calls": []}

    def add(self, state: dict[str, Any], chunk: LLMChunk) -> dict[str, Any]:
        parts = list(state["parts"])
        if chunk.text:
            parts.append(chunk.text)
        calls = list(state["tool_calls"])
        if chunk.tool_calls:
            calls.extend(chunk.tool_calls)
        return {"parts": parts, "tool_calls": calls}

    def finish(self, state: dict[str, Any], meta: StreamMeta) -> LLMResponse:
        return LLMResponse(
            text="".join(state["parts"]),
            tool_calls=state["tool_calls"],
            attempt_no=meta.attempt_no,
            chunk_count=meta.chunk_count,
        )


def build_mock_react_workflow(
    scripted_rounds: list[list[ToolCall]] | None = None,
    *,
    max_loop_iterations: int = 10,
) -> tuple[Workflow, dict[str, list[str]]]:
    """Build the mock ReAct workflow and return (workflow, execution_log)."""
    if scripted_rounds is None:
        scripted_rounds = [
            # Round 1: Tool A only
            [ToolCall(call_id="c1", kind="A", arg="search_docs")],
            # Round 2: Tool B only
            [ToolCall(call_id="c2", kind="B", arg="query_metrics")],
            # Round 3: Tool A + Tool B (A is slower than B -> out-of-order completion)
            [
                ToolCall(call_id="c3a", kind="A", arg="slow_a1"),
                ToolCall(call_id="c3b", kind="B", arg="fast_b1"),
                ToolCall(call_id="c3a2", kind="A", arg="slow_a2"),
            ],
            # Round 4: Final answer (no tool calls)
            [],
        ]

    log: dict[str, list[str]] = {"events": []}

    def start_op(prompt: str) -> dict[str, Any]:
        log["events"].append("start")
        return {"prompt": prompt}

    async def mock_llm_stream(req: dict[str, Any]) -> AsyncIterator[LLMChunk]:
        round_idx: int = req["round"]
        log["events"].append(f"llm:r{round_idx}")
        calls = scripted_rounds[round_idx] if round_idx < len(scripted_rounds) else []
        yield LLMChunk(text=f"[r{round_idx}] ")
        await asyncio.sleep(0.002)
        if calls:
            yield LLMChunk(text="calling tools", tool_calls=calls)
        else:
            yield LLMChunk(text=f"final answer for '{req['prompt']}' after {round_idx} tool rounds")

    async def tool_a_op(call: ToolCall) -> ToolResult:
        # Deliberately slower than Tool B to prove conditional join waits for out-of-order arrival
        await asyncio.sleep(0.02)
        log["events"].append(f"tool_a:{call.call_id}")
        return ToolResult(call_id=call.call_id, kind="A", output=f"A({call.arg})")

    async def tool_b_op(call: ToolCall) -> ToolResult:
        await asyncio.sleep(0.003)
        log["events"].append(f"tool_b:{call.call_id}")
        return ToolResult(call_id=call.call_id, kind="B", output=f"B({call.arg})")

    def complete_round_op(payload: dict[str, Any]) -> dict[str, Any]:
        round_idx = payload["round"]
        results: list[ToolResult] = payload["results"]
        log["events"].append(f"complete_round:r{round_idx}:n={len(results)}")
        return {"round": round_idx, "results": [r.model_dump() for r in results]}

    def finish_op(payload: dict[str, Any]) -> dict[str, Any]:
        log["events"].append("finish")
        return {
            "answer": payload["answer"],
            "rounds_completed": payload["round"],
            "history": list(payload["history"]),
        }

    def _select_tool_calls(kind: str):
        def _mapper(view: MappingView) -> list[ToolCall]:
            llm_out: LLMResponse = view.incoming[f"llm->map_tool_{kind.lower()}"]
            return [c for c in llm_out.tool_calls if c.kind == kind]

        return _mapper

    def _join_round_inputs(view: MappingView) -> dict[str, Any]:
        merged: list[ToolResult] = []
        if "map_tool_a->complete_round" in view.incoming:
            merged.extend(view.incoming["map_tool_a->complete_round"])
        if "map_tool_b->complete_round" in view.incoming:
            merged.extend(view.incoming["map_tool_b->complete_round"])
        return {"round": view.context["round"], "results": merged}

    def _append_history(view: OutputView) -> dict[str, Any]:
        prev = list(view.context.get("history", ()))
        prev.append(view.result)
        return {"history": prev, "round": view.context["round"] + 1}

    wf = Workflow(
        id="mock-react",
        entry="start",
        output_node="finish",
        max_loop_iterations=max_loop_iterations,
        initial_context={"round": 0, "history": []},
        nodes=[
            Node(
                id="start",
                executable=Operator(start_op, id="start"),
                input_mapping=InvocationInput,
                output_binding={"prompt": Result.prompt},
            ),
            Node(
                id="llm",
                executable=Operator(mock_llm_stream, id="mock_llm"),
                input_mapping={"prompt": Context.prompt, "round": Context.round, "history": Context.history},
                stream=Stream(reducer=LLMStreamReducer()),
            ),
            Node(
                id="map_tool_a",
                executable=Operator(tool_a_op, id="tool_a"),
                input_mapping=_select_tool_calls("A"),
                map=Map(max_parallelism=4),
            ),
            Node(
                id="map_tool_b",
                executable=Operator(tool_b_op, id="tool_b"),
                input_mapping=_select_tool_calls("B"),
                map=Map(max_parallelism=4),
            ),
            Node(
                id="complete_round",
                executable=Operator(complete_round_op, id="complete_round"),
                input_mapping=_join_round_inputs,
                output_binding=_append_history,
            ),
            Node(
                id="finish",
                executable=Operator(finish_op, id="finish"),
                input_mapping={
                    "answer": Incoming["llm->finish"].text,
                    "round": Context.round,
                    "history": Context.history,
                },
            ),
        ],
        edges=[
            Edge("start", "llm"),
            Edge(
                "llm",
                "map_tool_a",
                condition=lambda v: any(c.kind == "A" for c in v.result.tool_calls),
            ),
            Edge(
                "llm",
                "map_tool_b",
                condition=lambda v: any(c.kind == "B" for c in v.result.tool_calls),
            ),
            Edge(
                "llm",
                "finish",
                condition=lambda v: len(v.result.tool_calls) == 0,
            ),
            Edge("map_tool_a", "complete_round"),
            Edge("map_tool_b", "complete_round"),
            Edge("complete_round", "llm"),
        ],
    )
    return wf, log


async def main() -> None:
    wf, log = build_mock_react_workflow()
    rt = Runtime()
    res = await rt.run(wf, "Explain AutoAgent Core redesign")
    print("Status:", res.status)
    print("Answer:", res.output["answer"])
    print("Rounds completed:", res.output["rounds_completed"])
    print("Commit count:", res.commit_count)
    print("Execution events:", log["events"])


if __name__ == "__main__":
    asyncio.run(main())
