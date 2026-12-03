"""Minimal Workflow compiler: signature parsing, contract checks, single-entry loop validation."""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
import inspect
from typing import Any, get_args, get_origin, get_type_hints

from .contracts import DynamicDurable, OperatorContract, ValueContract
from .models import Edge, Map, Node, Operator, Ref, RetryPolicy, Stream, TimeoutPolicy, Workflow
from .resolver import ExecutableRef


class CompileError(ValueError):
    """Raised when a Workflow definition fails static compilation checks."""


@dataclass(frozen=True, slots=True)
class EdgeIR:
    id: str
    source: str
    target: str
    condition: Any
    on: str
    is_backedge: bool = False


@dataclass(frozen=True, slots=True)
class NodeIR:
    id: str
    executable: Operator | ExecutableRef
    contract: OperatorContract
    selected_input_contract: ValueContract | None
    unit_input_contract: ValueContract | None
    unit_output_contract: ValueContract
    node_output_contract: ValueContract
    input_mapping: Any  # Compiled: Ref | template | callable | None (0 business input)
    output_binding: Any
    map: Map | None
    stream: Stream | None
    retry: RetryPolicy | None
    timeout: TimeoutPolicy | None
    replay_safe: bool
    merge_p2_p6: bool
    loop_id: str | None = None
    is_loop_header: bool = False


@dataclass(frozen=True, slots=True)
class LoopIR:
    id: str
    header: str
    members: frozenset[str]
    backedges: frozenset[str]
    entry_edges: frozenset[str]
    exit_edges: frozenset[str]


@dataclass(frozen=True, slots=True)
class WorkflowIR:
    id: str
    version: str
    entry: str
    nodes: dict[str, NodeIR]
    edges: dict[str, EdgeIR]
    outgoing: dict[str, tuple[EdgeIR, ...]]
    incoming: dict[str, tuple[EdgeIR, ...]]
    loops: dict[str, LoopIR]
    exit_nodes: frozenset[str]
    max_steps: int
    max_loop_iterations: int
    initial_context: dict[str, Any]

    def node(self, node_id: str) -> NodeIR:
        return self.nodes[node_id]


def _is_async_callable(fn: Any) -> bool:
    if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn):
        return True
    if callable(fn) and not inspect.isfunction(fn) and not inspect.ismethod(fn):
        call_attr = getattr(fn, "__call__", None)
        if inspect.iscoroutinefunction(call_attr) or inspect.isasyncgenfunction(call_attr):
            return True
    return False


def _safe_type_hints(fn: Any, label: str) -> dict[str, Any]:
    """Resolve type hints strictly: unresolvable annotations raise CompileError (never silent fallback)."""
    raw_ann = getattr(fn, "__annotations__", None)
    if not raw_ann:
        return {}
    try:
        return get_type_hints(fn)
    except Exception as exc:
        raise CompileError(f"{label} has unresolvable type annotation: {exc}") from exc


def parse_operator_contract(op: Operator, stream: Stream | None = None) -> OperatorContract:
    """Parse and validate an Operator's real handler signature and contract.

    Explicit `op.contract` never bypasses handler arity, parameter-kind, stream shape,
    or typed signature compatibility checks. Missing annotations on plain functions/lambdas
    default to DynamicDurable; unresolvable annotations always fail with CompileError.
    """
    handler = op.handler
    if not callable(handler):
        raise CompileError(f"Operator {op.resolved_id!r} handler is not callable.")
    sig = inspect.signature(handler)
    params = list(sig.parameters.values())
    if len(params) > 1:
        raise CompileError(
            f"Operator {op.resolved_id!r} accepts {len(params)} parameters; "
            "Core prototype Operators accept 0 or 1 business input parameter (use get_resource() for external resources)."
        )

    hints = _safe_type_hints(handler, f"Operator {op.resolved_id!r}")
    if len(params) == 0:
        in_contract: ValueContract | None = None
    else:
        p = params[0]
        if p.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            raise CompileError(f"Operator {op.resolved_id!r} cannot use *args/**kwargs.")
        if p.kind == inspect.Parameter.KEYWORD_ONLY:
            raise CompileError(
                f"Operator {op.resolved_id!r} parameter {p.name!r} is keyword-only; "
                "Core prototype invokes 1-argument Operators positionally."
            )
        ann = hints.get(p.name, DynamicDurable)
        in_contract = ValueContract.from_annotation(ann)

    ret_ann = hints.get("return", DynamicDurable)
    is_gen = inspect.isasyncgenfunction(handler) or inspect.isgeneratorfunction(handler)
    origin = get_origin(ret_ann)
    is_iter_ann = origin in (AsyncIterator, Iterator) or (
        origin is not None and getattr(origin, "__name__", "") in ("AsyncIterator", "AsyncGenerator", "Iterator", "Generator")
    )

    if stream is not None:
        if not (is_gen or is_iter_ann):
            raise CompileError(
                f"Streaming node with Operator {op.resolved_id!r} requires a generator/async-generator "
                "or Iterator/AsyncIterator-annotated handler."
            )
        chunk_ann = DynamicDurable
        if is_iter_ann:
            args = get_args(ret_ann)
            if args:
                chunk_ann = args[0]
        chunk_contract = ValueContract.from_annotation(chunk_ann)
        r_hints = _safe_type_hints(stream.reducer.finish, f"StreamReducer.finish on {op.resolved_id!r}")
        out_ann = r_hints.get("return", DynamicDurable)
        out_contract = ValueContract.from_annotation(out_ann)
        inferred = OperatorContract(input=in_contract, output=out_contract, stream_chunk=chunk_contract)
    else:
        if is_gen or is_iter_ann:
            raise CompileError(f"Streaming operator {op.resolved_id!r} requires Node.stream=Stream(reducer).")
        out_contract = ValueContract.from_annotation(ret_ann)
        inferred = OperatorContract(input=in_contract, output=out_contract, stream_chunk=None)

    if op.contract is not None:
        declared = op.contract
        if (declared.input is None) != (inferred.input is None):
            raise CompileError(
                f"Operator {op.resolved_id!r} explicit contract input arity does not match handler signature."
            )
        if (declared.stream_chunk is None) != (stream is None):
            raise CompileError(
                f"Operator {op.resolved_id!r} explicit contract stream_chunk does not match Node.stream."
            )
        if not inferred.is_compatible_with(declared):
            raise CompileError(
                f"Operator {op.resolved_id!r} handler signature is incompatible with its explicit OperatorContract."
            )
        return declared

    return inferred


def _tarjan_sccs(nodes: list[str], adj: dict[str, list[str]]) -> list[list[str]]:
    """Iterative Tarjan SCC so deep chains (10k+ nodes) never hit Python recursion limits."""
    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    sccs: list[list[str]] = []

    for start in nodes:
        if start in indices:
            continue
        call_stack: list[tuple[str, int]] = [(start, 0)]
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        stack.append(start)
        on_stack.add(start)

        while call_stack:
            v, edge_idx = call_stack[-1]
            neighbors = adj.get(v, ())
            if edge_idx < len(neighbors):
                call_stack[-1] = (v, edge_idx + 1)
                w = neighbors[edge_idx]
                if w not in indices:
                    indices[w] = lowlink[w] = index_counter
                    index_counter += 1
                    stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    if indices[w] < lowlink[v]:
                        lowlink[v] = indices[w]
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    if lowlink[v] < lowlink[parent]:
                        lowlink[parent] = lowlink[v]
                if lowlink[v] == indices[v]:
                    comp: list[str] = []
                    while True:
                        w = stack.pop()
                        on_stack.remove(w)
                        comp.append(w)
                        if w == v:
                            break
                    sccs.append(comp)
    return sccs


def _has_cycle(nodes: set[str], adj: dict[str, list[str]]) -> bool:
    """Iterative 3-color cycle detection."""
    color: dict[str, int] = {}
    for start in nodes:
        if color.get(start, 0) != 0:
            continue
        stack: list[tuple[str, int]] = [(start, 0)]
        color[start] = 1
        while stack:
            u, idx = stack[-1]
            neighbors = adj.get(u, ())
            if idx < len(neighbors):
                stack[-1] = (u, idx + 1)
                v = neighbors[idx]
                if v not in nodes:
                    continue
                c = color.get(v, 0)
                if c == 1:
                    return True
                if c == 0:
                    color[v] = 1
                    stack.append((v, 0))
            else:
                color[u] = 2
                stack.pop()
    return False


def compile_workflow(workflow: Workflow) -> WorkflowIR:
    """Validate topology, contracts, mapping omission rules, pure hooks, and structured single-entry loops."""
    if not workflow.id or not workflow.id.strip():
        raise CompileError("Workflow id must be non-empty.")
    if not workflow.nodes:
        raise CompileError("Workflow must contain at least one Node.")

    raw_nodes: dict[str, Node] = {}
    for n in workflow.nodes:
        if not n.id or not n.id.strip():
            raise CompileError("Node id must be non-empty.")
        if n.id in raw_nodes:
            raise CompileError(f"Duplicate Node id: {n.id!r}.")
        if n.merge_p2_p6 and (not n.replay_safe or n.map is not None):
            raise CompileError(f"Node {n.id!r}: merge_p2_p6 requires replay_safe=True and non-Map node.")
        raw_nodes[n.id] = n

    entry = workflow.entry or workflow.nodes[0].id
    if entry not in raw_nodes:
        raise CompileError(f"Entry node {entry!r} does not exist.")

    raw_edges: dict[str, Edge] = {}
    adj: dict[str, list[str]] = {nid: [] for nid in raw_nodes}
    for e in workflow.edges:
        eid = e.resolved_id
        if eid in raw_edges:
            raise CompileError(f"Duplicate Edge id: {eid!r}.")
        if e.source not in raw_nodes:
            raise CompileError(f"Edge {eid!r} references unknown source {e.source!r}.")
        if e.target not in raw_nodes:
            raise CompileError(f"Edge {eid!r} references unknown target {e.target!r}.")
        if e.condition is not None and _is_async_callable(e.condition):
            raise CompileError(f"Edge {eid!r} condition must be a synchronous pure function.")
        raw_edges[eid] = e
        adj[e.source].append(e.target)

    # Check reachability from entry
    reachable: set[str] = set()
    stack = [entry]
    while stack:
        cur = stack.pop()
        if cur in reachable:
            continue
        reachable.add(cur)
        stack.extend(adj[cur])
    unreachable = set(raw_nodes) - reachable
    if unreachable:
        raise CompileError(f"Unreachable nodes from entry {entry!r}: {sorted(unreachable)}.")

    # Detect and validate structured single-entry loops
    sccs = _tarjan_sccs(list(raw_nodes), adj)
    loops: dict[str, LoopIR] = {}
    node_loop: dict[str, str] = {}
    loop_headers: set[str] = set()
    backedge_ids: set[str] = set()

    for comp in sccs:
        comp_set = set(comp)
        is_cycle = len(comp) > 1 or comp[0] in adj[comp[0]]
        if not is_cycle:
            continue
        entries: set[str] = set()
        if entry in comp_set:
            entries.add(entry)
        for e in raw_edges.values():
            if e.target in comp_set and e.source not in comp_set:
                entries.add(e.target)
        if len(entries) != 1:
            raise CompileError(
                f"Unsupported multi-entry/irreducible cycle {sorted(comp_set)} with entries {sorted(entries)}. "
                "Prototype supports only structured single-entry loops."
            )
        header = next(iter(entries))
        comp_backedges = {
            e.resolved_id for e in raw_edges.values() if e.source in comp_set and e.target == header
        }
        body_adj: dict[str, list[str]] = {n: [] for n in comp_set}
        for e in raw_edges.values():
            if e.source in comp_set and e.target in comp_set and e.resolved_id not in comp_backedges:
                body_adj[e.source].append(e.target)
        if _has_cycle(comp_set, body_adj):
            raise CompileError(
                f"Unsupported nested or crossing inner cycle inside loop headed by {header!r}. "
                "Prototype supports only single-level structured loops."
            )
        loop_id = f"loop:{header}"
        entry_edges = frozenset(
            e.resolved_id for e in raw_edges.values() if e.target == header and e.source not in comp_set
        )
        exit_edges = frozenset(
            e.resolved_id for e in raw_edges.values() if e.source in comp_set and e.target not in comp_set
        )
        loops[loop_id] = LoopIR(
            id=loop_id,
            header=header,
            members=frozenset(comp_set),
            backedges=frozenset(comp_backedges),
            entry_edges=entry_edges,
            exit_edges=exit_edges,
        )
        loop_headers.add(header)
        backedge_ids.update(comp_backedges)
        for nid in comp_set:
            node_loop[nid] = loop_id

    edges_ir: dict[str, EdgeIR] = {}
    outgoing: dict[str, list[EdgeIR]] = {nid: [] for nid in raw_nodes}
    incoming: dict[str, list[EdgeIR]] = {nid: [] for nid in raw_nodes}
    for eid, e in raw_edges.items():
        eir = EdgeIR(
            id=eid,
            source=e.source,
            target=e.target,
            condition=e.condition,
            on=e.on,
            is_backedge=eid in backedge_ids,
        )
        edges_ir[eid] = eir
        outgoing[e.source].append(eir)
        incoming[e.target].append(eir)

    # Compile nodes & contracts
    nodes_ir: dict[str, NodeIR] = {}
    for nid, n in raw_nodes.items():
        if n.stream is not None:
            for mname in ("initial", "add", "finish"):
                m = getattr(n.stream.reducer, mname, None)
                if m is None or not callable(m) or _is_async_callable(m):
                    raise CompileError(f"Node {nid!r} StreamReducer.{mname} must be a synchronous pure method.")

        if isinstance(n.executable, ExecutableRef):
            exe: Operator | ExecutableRef = n.executable
            contract = n.executable.expected_contract
            if contract is None:
                raise CompileError(f"Dynamic ExecutableRef on node {nid!r} must declare expected_contract.")
            if (contract.stream_chunk is not None) != (n.stream is not None):
                raise CompileError(f"Node {nid!r}: stream contract and Node.stream must match.")
        else:
            op = n.executable if isinstance(n.executable, Operator) else Operator(n.executable)
            exe = op
            contract = parse_operator_contract(op, n.stream)
            if n.stream is not None and n.timeout is not None and inspect.isgeneratorfunction(op.handler):
                raise CompileError(
                    f"Node {nid!r}: synchronous generator streaming with TimeoutPolicy cannot be safely "
                    "closed mid-execution in Python; use an async generator instead."
                )

        if n.input_mapping is not None and callable(n.input_mapping) and _is_async_callable(n.input_mapping):
            raise CompileError(f"Node {nid!r} input_mapping must be synchronous and pure.")
        if n.output_binding is not None:
            if callable(n.output_binding):
                if _is_async_callable(n.output_binding):
                    raise CompileError(f"Node {nid!r} output_binding must be synchronous and pure.")
            elif isinstance(n.output_binding, dict):
                _validate_output_binding(n.output_binding, nid)
            else:
                raise CompileError(
                    f"Node {nid!r} output_binding must be a dict template, synchronous callable, or None."
                )
        if n.map is not None and n.map.aggregate is not None and _is_async_callable(n.map.aggregate):
            raise CompileError(f"Node {nid!r} map.aggregate must be synchronous and pure.")

        unit_in = contract.input
        unit_out = contract.output
        if n.map is not None:
            if unit_in is None:
                raise CompileError(f"Map node {nid!r} requires an Operator accepting 1 unit input.")
            selected_in: ValueContract | None = ValueContract.list_of(unit_in)
            if n.map.aggregate is not None:
                agg_hints = _safe_type_hints(n.map.aggregate, f"Node {nid!r} map.aggregate")
                agg_ann = agg_hints.get("return", DynamicDurable)
                node_out = ValueContract.from_annotation(agg_ann)
            else:
                node_out = ValueContract.list_of(unit_out)
        else:
            selected_in = unit_in
            node_out = unit_out

        # Resolve input_mapping omission rules strictly at compile time
        inc_edges = incoming[nid]
        compiled_mapping = n.input_mapping
        if unit_in is None:
            if compiled_mapping is not None:
                raise CompileError(f"Node {nid!r} takes 0 business inputs; input_mapping must be omitted.")
        elif compiled_mapping is None:
            if nid == entry and not inc_edges:
                compiled_mapping = Ref("invocation_input")
            elif nid != entry and len(inc_edges) == 1 and not inc_edges[0].is_backedge:
                compiled_mapping = Ref("incoming", (inc_edges[0].id,))
            else:
                raise CompileError(
                    f"Node {nid!r} has multiple incoming paths or entry+loop mix and requires explicit input_mapping."
                )

        # Validate declarative input_mapping refs/domains & typed callable return annotation
        if compiled_mapping is not None:
            if callable(compiled_mapping):
                m_hints = _safe_type_hints(compiled_mapping, f"Node {nid!r} input_mapping")
                if "return" in m_hints and selected_in is not None:
                    ret_contract = ValueContract.from_annotation(m_hints["return"])
                    if not ret_contract.is_compatible_with(selected_in):
                        raise CompileError(
                            f"Node {nid!r} input_mapping returns {ret_contract.name}, "
                            f"which is incompatible with expected {selected_in.name}."
                        )
            else:
                _validate_input_mapping_refs(compiled_mapping, nid, {e.id for e in inc_edges})

        nodes_ir[nid] = NodeIR(
            id=nid,
            executable=exe,
            contract=contract,
            selected_input_contract=selected_in,
            unit_input_contract=unit_in,
            unit_output_contract=unit_out,
            node_output_contract=node_out,
            input_mapping=compiled_mapping,
            output_binding=n.output_binding,
            map=n.map,
            stream=n.stream,
            retry=n.retry,
            timeout=n.timeout,
            replay_safe=n.replay_safe,
            merge_p2_p6=n.merge_p2_p6,
            loop_id=node_loop.get(nid),
            is_loop_header=nid in loop_headers,
        )

    # Static edge contract compatibility checks for direct Incoming[edge_id] mappings
    for nid, nir in nodes_ir.items():
        if isinstance(nir.input_mapping, Ref) and nir.input_mapping.root == "incoming" and len(nir.input_mapping.path) == 1:
            key = nir.input_mapping.path[0]
            if key in edges_ir and nir.selected_input_contract is not None:
                src_edge = edges_ir[key]
                if src_edge.on == "complete":
                    src_out = nodes_ir[src_edge.source].node_output_contract
                    if not src_out.is_compatible_with(nir.selected_input_contract):
                        raise CompileError(
                            f"Type mismatch on edge {src_edge.id!r}: {src_edge.source} outputs {src_out.name}, "
                            f"but {nid} expects {nir.selected_input_contract.name}."
                        )

    if workflow.exit_nodes is not None:
        exit_nodes = frozenset(workflow.exit_nodes)
        unknown_exits = exit_nodes - set(raw_nodes)
        if unknown_exits:
            raise CompileError(f"Unknown exit_nodes: {sorted(unknown_exits)}.")
    elif workflow.output_node is not None:
        if workflow.output_node not in raw_nodes:
            raise CompileError(f"Unknown output_node: {workflow.output_node!r}.")
        exit_nodes = frozenset((workflow.output_node,))
    else:
        exit_nodes = frozenset(nid for nid in raw_nodes if not outgoing[nid])

    return WorkflowIR(
        id=workflow.id,
        version=workflow.version,
        entry=entry,
        nodes=nodes_ir,
        edges=edges_ir,
        outgoing={k: tuple(v) for k, v in outgoing.items()},
        incoming={k: tuple(v) for k, v in incoming.items()},
        loops=loops,
        exit_nodes=exit_nodes,
        max_steps=workflow.max_steps,
        max_loop_iterations=workflow.max_loop_iterations,
        initial_context=dict(workflow.initial_context),
    )


def _validate_input_mapping_refs(mapping: Any, node_id: str, valid_edge_ids: set[str]) -> None:
    if isinstance(mapping, Ref):
        if mapping.root == "result":
            raise CompileError(f"Node {node_id!r} input_mapping cannot reference Result.")
        if mapping.root == "incoming" and mapping.path and mapping.path[0] != "all":
            edge_key = mapping.path[0]
            if edge_key not in valid_edge_ids:
                raise CompileError(
                    f"Node {node_id!r} references unknown incoming edge {edge_key!r}; "
                    f"valid incoming edges: {sorted(valid_edge_ids)}."
                )
    elif isinstance(mapping, dict):
        for k, v in mapping.items():
            if not isinstance(k, str):
                raise CompileError(f"Node {node_id!r} input_mapping dict keys must be str, got {type(k).__name__}.")
            _validate_input_mapping_refs(v, node_id, valid_edge_ids)
    elif isinstance(mapping, (list, tuple)):
        for v in mapping:
            _validate_input_mapping_refs(v, node_id, valid_edge_ids)


def _validate_output_binding(binding: dict[Any, Any], node_id: str) -> None:
    for k, v in binding.items():
        if not isinstance(k, str):
            raise CompileError(f"Node {node_id!r} output_binding keys must be str, got {type(k).__name__}.")
        _validate_output_refs(v, node_id)


def _validate_output_refs(val: Any, node_id: str) -> None:
    if isinstance(val, Ref):
        if val.root == "incoming":
            raise CompileError(f"Node {node_id!r} output_binding cannot reference Incoming.")
    elif isinstance(val, dict):
        for v in val.values():
            _validate_output_refs(v, node_id)
    elif isinstance(val, (list, tuple)):
        for v in val:
            _validate_output_refs(v, node_id)
