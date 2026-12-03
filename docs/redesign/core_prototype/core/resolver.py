"""Generic ExecutableResolver interface for dynamic per-attempt selection."""

from __future__ import annotations

from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Any, Protocol

from .contracts import OperatorContract


@dataclass(frozen=True, slots=True)
class AttemptSummary:
    """Compact outcome of a previous attempt passed directly to resolver."""

    attempt_no: int
    operator_id: str
    operator_version: str
    outcome: str  # "failed" | "timeout" | "unknown" | "cancelled"
    error_type: str | None = None
    error_message: str | None = None
    stream_emitted: bool = False


@dataclass(frozen=True, slots=True)
class ResolveInfo:
    """Context provided to ExecutableResolver before authorizing a new attempt."""

    invocation_id: str
    node_id: str
    occurrence_id: str
    unit_id: str
    unit_index: int
    attempt_no: int
    unit_input: Any
    previous_attempts: tuple[AttemptSummary, ...] = ()


@dataclass(frozen=True, slots=True)
class AttemptOutcome:
    """Observation emitted after an attempt settles (optional feedback)."""

    invocation_id: str
    node_id: str
    occurrence_id: str
    unit_id: str
    attempt_no: int
    operator_id: str
    operator_version: str
    outcome: str  # "completed" | "failed" | "timeout" | "unknown" | "cancelled"
    duration_ms: float
    error_type: str | None = None
    stream_emitted: bool = False


class ExecutableResolver(Protocol):
    """External strategy resolving an ExecutableRef to a concrete Operator."""

    def resolve(self, ref: Any, info: ResolveInfo) -> Any | Awaitable[Any]: ...

    def observe(self, outcome: AttemptOutcome) -> None | Awaitable[None]: ...


@dataclass(frozen=True, slots=True)
class ExecutableRef:
    """Dynamic executable reference carrying an expected contract."""

    ref_id: str
    expected_contract: OperatorContract
    version: str = "1"
    resolver_timeout_seconds: float = 5.0
    max_resolve_retries: int = 1
