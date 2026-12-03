"""Minimal immutable RuntimeState root, Trace records, and InMemoryCommitStore (P0/P1/P2/P5/P6/P8)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
import time
from typing import Any, Literal, Protocol

from .values import EMPTY_MAP, FrozenMap, freeze


class WorkflowError(RuntimeError):
    """Base runtime error for Core prototype."""


class MappingError(WorkflowError):
    """Raised when input_mapping or output_binding fails (missing key / bad shape)."""


class ContextConflictError(WorkflowError):
    """Raised when concurrent branches write to the same InvocationContext key."""


class CommitFailedError(WorkflowError):
    """Raised when the CommitStore rejects/fails an atomic commit."""


class WorkflowDeadlockError(WorkflowError):
    """Raised when no runnable tasks remain while unresolved dependencies exist."""


class UnknownOutcomeError(WorkflowError):
    """Raised when an attempt times out / outcome is unknown and node is not replay_safe."""


class ResolverError(WorkflowError):
    """Raised when ExecutableResolver fails, times out, or returns an incompatible Operator."""


CommitKind = Literal["P0", "P1", "P2", "P5", "P6", "P2+P6", "P8"]


@dataclass(frozen=True, slots=True)
class UnitState:
    unit_id: str
    unit_index: int
    status: str  # "authorized" | "completed" | "retry_due" | "failed" | "unknown"
    operator_id: str
    operator_version: str
    attempt_no: int
    attempt_token: str
    result: Any = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class OccurrenceState:
    occurrence_id: str
    node_id: str
    iteration: int
    status: str  # "active" | "finalizing" | "completed" | "failed"
    units: FrozenMap = field(default_factory=lambda: EMPTY_MAP)  # unit_id -> UnitState
    result: Any = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class RuntimeState:
    """Immutable committed root; top-level context uses shallow copy with shared frozen values."""

    invocation_id: str
    workflow_id: str
    workflow_version: str
    status: str  # "running" | "completed" | "failed"
    sequence: int = 0
    context: FrozenMap = field(default_factory=lambda: EMPTY_MAP)
    context_versions: FrozenMap = field(default_factory=lambda: EMPTY_MAP)  # top-level key -> int version
    active_occurrences: FrozenMap = field(default_factory=lambda: EMPTY_MAP)  # occurrence_id -> OccurrenceState
    output: Any = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class CommitRecord:
    invocation_id: str
    sequence: int
    kind: CommitKind
    node_id: str | None = None
    occurrence_id: str | None = None
    unit_id: str | None = None
    attempt_no: int | None = None
    operator_id: str | None = None
    operator_version: str | None = None
    timestamp_ns: int = field(default_factory=time.perf_counter_ns)


@dataclass(frozen=True, slots=True)
class TraceEvent:
    invocation_id: str
    kind: str  # "commit" | "attempt_started" | "attempt_completed" | "attempt_failed" | "attempt_timeout" | "stream_chunk" | "user_event"
    node_id: str | None = None
    occurrence_id: str | None = None
    unit_id: str | None = None
    attempt_no: int | None = None
    attempt_token: str | None = None
    operator_id: str | None = None
    operator_version: str | None = None
    chunk_seq: int | None = None
    commit_kind: str | None = None
    duration_ms: float | None = None
    payload: Any = None
    timestamp_ns: int = field(default_factory=time.perf_counter_ns)


class CommitStore(Protocol):
    """Replaceable single atomic commit boundary per Invocation."""

    async def commit(
        self,
        expected_sequence: int,
        candidate: RuntimeState,
        record: CommitRecord,
    ) -> None: ...


class InMemoryCommitStore:
    """In-memory atomic CommitStore with optional fault injection for testing."""

    def __init__(
        self,
        *,
        fail_predicate: Callable[[CommitRecord], bool] | None = None,
        record_commits: bool = True,
    ) -> None:
        self._states: dict[str, RuntimeState] = {}
        self._commits: list[CommitRecord] = []
        self._fail_predicate = fail_predicate
        self._record_commits = record_commits
        self.commit_count = 0

    @property
    def commits(self) -> tuple[CommitRecord, ...]:
        return tuple(self._commits)

    def state(self, invocation_id: str) -> RuntimeState | None:
        return self._states.get(invocation_id)

    async def commit(
        self,
        expected_sequence: int,
        candidate: RuntimeState,
        record: CommitRecord,
    ) -> None:
        current = self._states.get(candidate.invocation_id)
        current_seq = current.sequence if current is not None else 0
        if current_seq != expected_sequence:
            raise CommitFailedError(
                f"Sequence mismatch for {candidate.invocation_id}: expected {expected_sequence}, actual {current_seq}."
            )
        if self._fail_predicate is not None and self._fail_predicate(record):
            raise CommitFailedError(f"Injected commit failure on {record.kind} (seq={record.sequence}).")
        self._states[candidate.invocation_id] = candidate
        self.commit_count += 1
        if self._record_commits:
            self._commits.append(record)


def apply_context_updates(
    state: RuntimeState,
    updates: dict[str, Any],
    deletes: set[str],
    base_versions: dict[str, int],
) -> tuple[FrozenMap, FrozenMap]:
    """Check same-key write-write conflict against base_versions and return new (context, versions)."""
    if not updates and not deletes:
        return state.context, state.context_versions
    touched = set(updates) | deletes
    cur_versions = state.context_versions
    for key in touched:
        cur_v = cur_versions.get(key, 0)
        base_v = base_versions.get(key, 0)
        if cur_v != base_v:
            raise ContextConflictError(
                f"Concurrent write conflict on InvocationContext key {key!r}: "
                f"prepared at version {base_v}, current version {cur_v}."
            )
    new_ctx = state.context.with_updates(updates, deletes)
    new_vers_dict = dict(cur_versions)
    for key in touched:
        new_vers_dict[key] = cur_versions.get(key, 0) + 1
    return new_ctx, FrozenMap._wrap_owned(new_vers_dict)


def with_occurrence(state: RuntimeState, occ: OccurrenceState) -> RuntimeState:
    return replace(state, sequence=state.sequence + 1, active_occurrences=state.active_occurrences.with_updates({occ.occurrence_id: occ}, freeze_values=False))


def without_occurrences(state: RuntimeState, occ_ids: set[str]) -> FrozenMap:
    if not occ_ids:
        return state.active_occurrences
    return state.active_occurrences.with_updates({}, occ_ids)
