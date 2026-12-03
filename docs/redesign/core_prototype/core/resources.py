"""ContextVar-isolated external resource access with attempt lifecycle revocation."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any


class ResourceError(RuntimeError):
    """Raised when a resource is missing, revoked, or accessed outside an active Operator."""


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


@dataclass(slots=True)
class _ActiveAttemptScope:
    """Mutable lifecycle token so leaked child tasks/threads fail after attempt exits."""

    resources: Mapping[str, Any]
    info: ExecutionInfo
    active: bool = True

    def revoke(self) -> None:
        self.active = False


_PURE_STAGE = object()
_current_scope: ContextVar[_ActiveAttemptScope | object | None] = ContextVar(
    "proto_current_scope", default=None
)


def get_resource(name: str) -> Any:
    """Access a bound external resource inside an active Operator (forbidden in pure hooks or ended attempts)."""
    scope = _current_scope.get()
    if scope is _PURE_STAGE:
        raise ResourceError(
            f"External resource {name!r} cannot be accessed inside pure mapping/binding/condition/reducer."
        )
    if scope is None:
        raise ResourceError("get_resource() is only available inside an executing Operator.")
    assert isinstance(scope, _ActiveAttemptScope)
    if not scope.active:
        raise ResourceError(
            f"Attempt scope for {scope.info.node_id!r} ({scope.info.attempt_token}) has ended; "
            f"cannot access external resource {name!r}."
        )
    if name not in scope.resources:
        raise ResourceError(f"External resource {name!r} is not bound for this Invocation.")
    return scope.resources[name]


def current_execution() -> ExecutionInfo:
    """Return the active Unit/Attempt identity inside an executing Operator."""
    scope = _current_scope.get()
    if scope is _PURE_STAGE or scope is None:
        raise ResourceError("current_execution() is only available inside an executing Operator.")
    assert isinstance(scope, _ActiveAttemptScope)
    if not scope.active:
        raise ResourceError(
            f"Attempt scope for {scope.info.node_id!r} ({scope.info.attempt_token}) has ended."
        )
    return scope.info


def create_attempt_scope(resources: Mapping[str, Any], info: ExecutionInfo) -> _ActiveAttemptScope:
    return _ActiveAttemptScope(resources=resources, info=info, active=True)


@contextmanager
def activate_attempt_scope(scope: _ActiveAttemptScope):
    tok = _current_scope.set(scope)
    try:
        yield scope
    finally:
        _current_scope.reset(tok)


@contextmanager
def operator_scope(resources: Mapping[str, Any], info: ExecutionInfo):
    scope = _ActiveAttemptScope(resources=resources, info=info, active=True)
    tok = _current_scope.set(scope)
    try:
        yield scope
    finally:
        scope.revoke()
        _current_scope.reset(tok)


@contextmanager
def pure_stage_scope():
    tok = _current_scope.set(_PURE_STAGE)
    try:
        yield
    finally:
        _current_scope.reset(tok)
