"""ContextVar-isolated external resource access and execution identity."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any


class ResourceError(RuntimeError):
    """Raised when a resource is missing or accessed outside an Operator."""


@dataclass(frozen=True, slots=True)
class ExecutionInfo:
    """Read-only identity of the currently running Unit attempt."""

    invocation_id: str
    node_id: str
    occurrence_id: str
    unit_id: str
    unit_index: int
    attempt_no: int
    attempt_token: str
    operator_id: str
    operator_version: str

    def key(self, name: str) -> str:
        """Derive a stable idempotency key for this logical unit (stable across retries)."""
        if not name or not name.strip():
            raise ValueError("Idempotency key name must be non-empty.")
        return f"{self.invocation_id}:{self.occurrence_id}:{self.unit_id}:{name}"


_PURE_STAGE = object()
_current_resources: ContextVar[Mapping[str, Any] | object | None] = ContextVar(
    "proto_current_resources", default=None
)
_current_execution: ContextVar[ExecutionInfo | None] = ContextVar(
    "proto_current_execution", default=None
)


def get_resource(name: str) -> Any:
    """Access a bound external resource inside an Operator (forbidden in pure hooks)."""
    scope = _current_resources.get()
    if scope is _PURE_STAGE:
        raise ResourceError(
            f"External resource {name!r} cannot be accessed inside pure mapping/binding/condition/reducer."
        )
    if scope is None:
        raise ResourceError("get_resource() is only available inside an executing Operator.")
    assert isinstance(scope, Mapping)
    if name not in scope:
        raise ResourceError(f"External resource {name!r} is not bound for this Invocation.")
    return scope[name]


def current_execution() -> ExecutionInfo:
    """Return the active Unit/Attempt identity inside an Operator."""
    info = _current_execution.get()
    if info is None:
        raise ResourceError("current_execution() is only available inside an executing Operator.")
    return info


@contextmanager
def operator_scope(resources: Mapping[str, Any], info: ExecutionInfo):
    t_res = _current_resources.set(resources)
    t_exec = _current_execution.set(info)
    try:
        yield
    finally:
        _current_execution.reset(t_exec)
        _current_resources.reset(t_res)


@contextmanager
def pure_stage_scope():
    t_res = _current_resources.set(_PURE_STAGE)
    t_exec = _current_execution.set(None)
    try:
        yield
    finally:
        _current_execution.reset(t_exec)
        _current_resources.reset(t_res)
