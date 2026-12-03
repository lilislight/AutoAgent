"""Tests for Workflow compiler, contracts, mapping omission, immutability, and pure hooks."""

from __future__ import annotations

import asyncio
from typing import Any

from pydantic import BaseModel
import pytest

from core import (
    CompileError,
    Context,
    ContractError,
    DELETE,
    Edge,
    Incoming,
    InvocationInput,
    Literal,
    Map,
    MappingError,
    MappingView,
    Node,
    Operator,
    OutputView,
    ResourceError,
    Result,
    Runtime,
    Workflow,
    compile_workflow,
    get_resource,
)


class ItemA(BaseModel):
    x: int


class ItemB(BaseModel):
    y: str


def test_compile_rejects_topology_and_signature_errors() -> None:
    def ok_op(x: int) -> int:
        return x

    def two_args(x: int, y: int) -> int:
        return x + y

    def varargs(*args: Any) -> int:
        return 1

    async def async_cond(v: Any) -> bool:
        return True

    async def async_map(v: MappingView) -> int:
        return 1

    # Duplicate node
    with pytest.raises(CompileError, match="Duplicate Node"):
        compile_workflow(Workflow("w", [Node("a", ok_op), Node("a", ok_op)], []))

    # Unreachable node
    with pytest.raises(CompileError, match="Unreachable"):
        compile_workflow(Workflow("w", [Node("a", ok_op), Node("b", ok_op)], []))

    # 2-parameter Operator rejected (use get_resource for external resources)
    with pytest.raises(CompileError, match="0 or 1 business input"):
        compile_workflow(Workflow("w", [Node("a", two_args)], []))

    # *args rejected
    with pytest.raises(CompileError, match="\\*args"):
        compile_workflow(Workflow("w", [Node("a", varargs)], []))

    # Async condition / input_mapping rejected
    with pytest.raises(CompileError, match="synchronous pure"):
        compile_workflow(
            Workflow("w", [Node("a", ok_op), Node("b", ok_op)], [Edge("a", "b", condition=async_cond)])  # type: ignore[arg-type]
        )
    with pytest.raises(CompileError, match="synchronous and pure"):
        compile_workflow(Workflow("w", [Node("a", ok_op, input_mapping=async_map)], []))

    # Map on 0-input Operator rejected
    with pytest.raises(CompileError, match="1 unit input"):
        compile_workflow(Workflow("w", [Node("a", lambda: 1, map=Map())], []))

    # merge_p2_p6 requires replay_safe=True and non-Map
    with pytest.raises(CompileError, match="merge_p2_p6"):
        compile_workflow(Workflow("w", [Node("a", ok_op, merge_p2_p6=True)], []))
    with pytest.raises(CompileError, match="merge_p2_p6"):
        compile_workflow(Workflow("w", [Node("a", ok_op, map=Map(), replay_safe=True, merge_p2_p6=True)], []))


def test_compile_rejects_irreducible_and_nested_cycles() -> None:
    def noop(x: int) -> int:
        return x

    # Multi-entry cycle: entry -> a, entry -> b, a <-> b
    wf_multi_entry = Workflow(
        id="bad-multi-entry",
        entry="start",
        nodes=[
            Node("start", noop),
            Node("a", noop, input_mapping=Literal(1)),
            Node("b", noop, input_mapping=Literal(1)),
        ],
        edges=[
            Edge("start", "a"),
            Edge("start", "b"),
            Edge("a", "b"),
            Edge("b", "a"),
        ],
    )
    with pytest.raises(CompileError, match="multi-entry"):
        compile_workflow(wf_multi_entry)

    # Nested cycle: header -> mid -> tail -> header AND tail -> mid
    wf_nested = Workflow(
        id="bad-nested",
        entry="header",
        nodes=[
            Node("header", noop, input_mapping=Literal(1)),
            Node("mid", noop, input_mapping=Literal(1)),
            Node("tail", noop, input_mapping=Literal(1)),
        ],
        edges=[
            Edge("header", "mid"),
            Edge("mid", "tail"),
            Edge("tail", "header"),
            Edge("tail", "mid"),
        ],
    )
    with pytest.raises(CompileError, match="nested or crossing"):
        compile_workflow(wf_nested)


def test_compile_input_mapping_omission_and_static_type_check() -> None:
    def zero_in() -> int:
        return 42

    def prod_a(x: int) -> ItemA:
        return ItemA(x=x)

    def cons_b(b: ItemB) -> str:
        return b.y

    def add_one(x: int) -> int:
        return x + 1

    # 0-input node with explicit input_mapping fails
    with pytest.raises(CompileError, match="0 business inputs"):
        compile_workflow(Workflow("w", [Node("a", zero_in, input_mapping=InvocationInput)], []))

    # Multi-incoming node omitting input_mapping fails
    with pytest.raises(CompileError, match="requires explicit input_mapping"):
        compile_workflow(
            Workflow(
                "w",
                [Node("a", add_one), Node("b", add_one), Node("c", add_one)],
                [Edge("a", "b"), Edge("a", "c"), Edge("b", "c")],
            )
        )

    # Unknown incoming edge reference fails
    with pytest.raises(CompileError, match="unknown incoming edge"):
        compile_workflow(
            Workflow(
                "w",
                [Node("a", add_one), Node("b", add_one, input_mapping=Incoming["nope->b"])],
                [Edge("a", "b")],
            )
        )

    # Static edge contract mismatch: ItemA -> ItemB
    with pytest.raises(CompileError, match="Type mismatch"):
        compile_workflow(
            Workflow(
                "w",
                [Node("a", prod_a), Node("b", cons_b)],
                [Edge("a", "b")],
            )
        )


def test_declarative_and_callable_mapping_equivalence_and_missing_vs_none() -> None:
    def combine(d: dict[str, Any]) -> dict[str, Any]:
        return {"sum": d["a"] + d["b"], "opt": d["opt"]}

    wf_decl = Workflow(
        id="decl",
        initial_context={"b": 10, "opt": None},
        nodes=[
            Node(
                "n",
                combine,
                input_mapping={"a": InvocationInput.a, "b": Context.b, "opt": Context.opt},
                output_binding={"b": DELETE, "total": Result.sum},
            )
        ],
        edges=[],
    )
    wf_fn = Workflow(
        id="fn",
        initial_context={"b": 10, "opt": None},
        nodes=[
            Node(
                "n",
                combine,
                input_mapping=lambda v: {
                    "a": v.invocation_input["a"],
                    "b": v.context["b"],
                    "opt": v.context["opt"],
                },
                output_binding=lambda v: {"b": DELETE, "total": v.result["sum"]},
            )
        ],
        edges=[],
    )

    rt = Runtime()
    r1 = asyncio.run(rt.run(wf_decl, {"a": 5}))
    r2 = asyncio.run(rt.run(wf_fn, {"a": 5}))
    assert r1.output == r2.output == {"sum": 15, "opt": None}
    assert "b" not in r1.context and "b" not in r2.context
    assert r1.context["total"] == r2.context["total"] == 15

    # Missing key must raise MappingError (distinct from explicit None above)
    wf_missing = Workflow(
        id="missing",
        initial_context={},
        nodes=[Node("n", combine, input_mapping={"a": InvocationInput.a, "b": Context.missing_key, "opt": Literal(None)})],
        edges=[],
    )
    with pytest.raises(MappingError, match="Missing key"):
        asyncio.run(rt.run(wf_missing, {"a": 1}))


def test_immutability_and_pure_hook_resource_guard() -> None:
    def mutate_and_return(x: dict[str, Any]) -> dict[str, Any]:
        x["items"].append("mutated_in_op")
        return x

    wf = Workflow(
        id="immut",
        initial_context={"seed": {"items": ["orig"]}},
        nodes=[
            Node("n", mutate_and_return, input_mapping=Context.seed, output_binding={"out": Result}),
        ],
        edges=[],
    )
    rt = Runtime()
    res = asyncio.run(rt.run(wf))
    # Committed seed in context must remain untouched
    assert list(res.context["seed"]["items"]) == ["orig"]
    assert list(res.context["out"]["items"]) == ["orig", "mutated_in_op"]
    # FrozenMap cannot be mutated
    with pytest.raises((TypeError, AttributeError)):
        res.context["seed"] = "hacked"  # type: ignore[index]

    # Pure hook attempting get_resource() must fail with ResourceError
    wf_pure_guard = Workflow(
        id="pure-guard",
        nodes=[
            Node(
                "n",
                lambda x: x,
                input_mapping=lambda v: get_resource("db"),
            )
        ],
        edges=[],
    )
    with pytest.raises(ResourceError, match="pure mapping"):
        asyncio.run(rt.run(wf_pure_guard, resources={"db": object()}))
