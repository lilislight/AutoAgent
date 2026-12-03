"""Authoring models: Workflow, Node, Edge, Operator, Map, Stream, Policies, Refs."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal as TypingLiteral, Protocol

from .contracts import OperatorContract
from .resolver import ExecutableRef


class _DeleteSentinel:
    def __repr__(self) -> str:
        return "DELETE"


DELETE = _DeleteSentinel()


@dataclass(frozen=True, slots=True)
class Ref:
    """Declarative reference inside input_mapping or output_binding."""

    root: TypingLiteral["context", "incoming", "invocation_input", "result", "literal"]
    path: tuple[str, ...] = ()
    value: Any = None  # used when root == "literal"

    def __getattr__(self, name: str) -> "Ref":
        if name.startswith("_"):
            raise AttributeError(name)
        return Ref(self.root, (*self.path, name))

    def __getitem__(self, key: str) -> "Ref":
        if not isinstance(key, str) or not key:
            raise KeyError("Ref key must be a non-empty string.")
        parts = tuple(key.split(".")) if "." in key else (key,)
        return Ref(self.root, (*self.path, *parts))


class _RefRoot:
    __slots__ = ("_root",)

    def __init__(self, root: TypingLiteral["context", "incoming", "invocation_input", "result"]) -> None:
        self._root = root

    def __getattr__(self, name: str) -> Ref:
        if name.startswith("_"):
            raise AttributeError(name)
        return Ref(self._root, (name,))

    def __getitem__(self, key: str) -> Ref:
        if not isinstance(key, str) or not key:
            raise KeyError("Ref key must be a non-empty string.")
        parts = tuple(key.split(".")) if "." in key else (key,)
        return Ref(self._root, parts)


Context = _RefRoot("context")
Incoming = _RefRoot("incoming")
InvocationInput = Ref("invocation_input")
Result = Ref("result")


def Literal(value: Any) -> Ref:
    return Ref("literal", value=value)


@dataclass(frozen=True, slots=True)
class MappingView:
    """Read-only view passed to pure synchronous input_mapping callables."""

    context: Mapping[str, Any]
    incoming: Mapping[str, Any]
    invocation_input: Any


@dataclass(frozen=True, slots=True)
class OutputView:
    """Read-only view passed to pure synchronous output_binding callables."""

    result: Any
    context: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class ConditionView:
    """Read-only view passed to pure synchronous edge condition callables."""

    result: Any
    context: Mapping[str, Any]
    error: Exception | None = None


@dataclass(frozen=True, slots=True)
class AggregationView:
    """Read-only view passed to pure synchronous Map aggregation callables."""

    inputs: tuple[Any, ...]
    outputs: tuple[Any, ...]
    context: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class StreamMeta:
    """Provenance metadata passed to StreamReducer.finish()."""

    invocation_id: str
    occurrence_id: str
    unit_id: str
    attempt_no: int
    attempt_token: str
    operator_id: str
    operator_version: str
    chunk_count: int


class StreamReducer(Protocol):
    """Per-attempt reducer turning streamed chunks into a final business result."""

    def initial(self) -> Any: ...
    def add(self, state: Any, chunk: Any) -> Any: ...
    def finish(self, state: Any, meta: StreamMeta) -> Any: ...


@dataclass(frozen=True, slots=True)
class Stream:
    reducer: StreamReducer
    retry_after_emit: bool = True


@dataclass(frozen=True, slots=True)
class Map:
    max_parallelism: int = 8
    aggregate: Callable[[AggregationView], Any] | None = None
    fail_fast: bool = True

    def __post_init__(self) -> None:
        if type(self.max_parallelism) is not int or self.max_parallelism < 1:
            raise ValueError("Map max_parallelism must be a positive integer.")
        if self.fail_fast is not True:
            raise ValueError("Prototype 01.1 Map only supports fail_fast=True (cancel/stop on terminal unit failure).")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 1
    backoff_seconds: float = 0.0
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    def __post_init__(self) -> None:
        if type(self.max_attempts) is not int or self.max_attempts < 1:
            raise ValueError("RetryPolicy max_attempts must be >= 1.")
        if self.backoff_seconds < 0:
            raise ValueError("RetryPolicy backoff_seconds must be >= 0.")


@dataclass(frozen=True, slots=True)
class TimeoutPolicy:
    seconds: float

    def __post_init__(self) -> None:
        if isinstance(self.seconds, bool) or not isinstance(self.seconds, (int, float)) or self.seconds <= 0:
            raise ValueError("TimeoutPolicy seconds must be positive.")


@dataclass(frozen=True, slots=True)
class Operator:
    """Reusable executable unit: 0 or 1 business input -> 1 business output (or stream)."""

    handler: Callable[..., Any]
    id: str | None = None
    version: str = "1"
    contract: OperatorContract | None = None

    @property
    def resolved_id(self) -> str:
        return self.id or getattr(self.handler, "__qualname__", None) or getattr(self.handler, "__name__", "operator")


@dataclass(frozen=True, slots=True)
class Node:
    id: str
    executable: Callable[..., Any] | Operator | ExecutableRef
    input_mapping: Any = None  # Ref | dict/list template | sync callable | None (omitted)
    output_binding: Any = None  # dict template | sync callable | None
    map: Map | None = None
    stream: Stream | None = None
    retry: RetryPolicy | None = None
    timeout: TimeoutPolicy | None = None
    replay_safe: bool = False  # True allows retry on timeout/unknown & optional P2/P6 merge
    merge_p2_p6: bool = False  # Opt-in P2/P6 merge for replay_safe single-unit nodes


@dataclass(frozen=True, slots=True)
class Edge:
    source: str
    target: str
    condition: Callable[[ConditionView], bool] | None = None
    id: str | None = None
    on: TypingLiteral["complete", "error"] = "complete"

    @property
    def resolved_id(self) -> str:
        return self.id or f"{self.source}->{self.target}"


@dataclass(frozen=True, slots=True)
class Workflow:
    id: str
    nodes: tuple[Node, ...] | list[Node]
    edges: tuple[Edge, ...] | list[Edge]
    entry: str | None = None
    version: str = "1"
    max_steps: int = 5000
    max_loop_iterations: int = 2000
    output_node: str | None = None
    exit_nodes: tuple[str, ...] | None = None
    initial_context: Mapping[str, Any] = field(default_factory=dict)
