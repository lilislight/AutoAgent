"""One semantic execution boundary and its atomic, replayable StateDelta."""

from __future__ import annotations

from collections.abc import Mapping
from .clocks import unix_time_us
from dataclasses import dataclass, field, fields
from typing import ClassVar, Literal, TypeAlias
from uuid import uuid4

from .signals import SignalAccepted, SignalsReceived, SignalReceiptReleased
from .operations import StateDelta
from .values import DurableValue, freeze, thaw
from ..context import ContextOperation, ContextPatch


RUNTIME_EVENT_SCHEMA_VERSION = 19


@dataclass(frozen=True, slots=True)
class RuntimeErrorInfo:
    type: str
    message: str
    code: str | None = None
    phase: str | None = None
    cause: str | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.type, str)
            or not self.type.strip()
            or not isinstance(self.message, str)
            or not self.message.strip()
        ):
            raise ValueError("Runtime error type and message cannot be empty.")
        for name, value in (
            ("code", self.code),
            ("phase", self.phase),
            ("cause", self.cause),
        ):
            if value is not None and (
                not isinstance(value, str) or not value.strip()
            ):
                raise ValueError(f"Runtime error {name} must be a non-empty string.")


@dataclass(frozen=True, slots=True)
class SessionOpened:
    kind: ClassVar[str] = "session.opened"
    context: DurableValue

    def __post_init__(self) -> None:
        object.__setattr__(self, "context", freeze(self.context))


@dataclass(frozen=True, slots=True)
class InvocationStarted:
    kind: ClassVar[str] = "invocation.started"
    workflow_id: str
    workflow_revision_id: str
    entry_node_id: str
    input: DurableValue

    def __post_init__(self) -> None:
        object.__setattr__(self, "input", freeze(self.input))


@dataclass(frozen=True, slots=True)
class InvocationForked:
    """Initialize a new identity from a frozen, independently owned historical cut."""
    kind: ClassVar[str] = 'invocation.forked'
    workflow_id: str
    workflow_revision_id: str
    entry_node_id: str
    source_session_id: str
    source_invocation_id: str
    source_sequence: int
    source_event_id: str
    source_root_invocation_id: str
    root_invocation_id: str
    source_call_ids: DurableValue = field(default_factory=dict)
    inherited_occurrences: DurableValue = field(default_factory=dict)
    initialization_events: int = 1

    def __post_init__(self):
        object.__setattr__(self, 'source_call_ids', freeze(self.source_call_ids))
        object.__setattr__(self, 'inherited_occurrences', freeze(self.inherited_occurrences))


@dataclass(frozen=True, slots=True)
class ForkStateImported(InvocationForked):
    kind: ClassVar[str] = 'fork.state_imported'


@dataclass(frozen=True, slots=True)
class ForkInitialized:
    """Root boundary after every member of the new graph is initialized."""
    kind: ClassVar[str] = 'fork.initialized'
    root_invocation_id: str
    session_count: int


@dataclass(frozen=True, slots=True)
class SignalInherited:
    kind: ClassVar[str] = 'signal.inherited'
    message_id: str
    source_message_id: str
    endpoint: str


@dataclass(frozen=True, slots=True)
class InvocationCompleted:
    kind: ClassVar[str] = "invocation.completed"
    output: DurableValue

    def __post_init__(self) -> None:
        object.__setattr__(self, "output", freeze(self.output))


@dataclass(frozen=True, slots=True)
class InvocationSettling:
    kind: ClassVar[str] = "invocation.settling"
    outcome: Literal["completed", "failed", "cancelled"]
    output: DurableValue = None
    error: RuntimeErrorInfo | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        if self.outcome not in {"completed", "failed", "cancelled"}:
            raise ValueError("Invalid settling outcome.")
        if (self.outcome == "failed") != (self.error is not None):
            raise ValueError("Only failed settling requires an error.")
        if self.outcome != "completed" and self.output is not None:
            raise ValueError("Only successful settling may retain output.")
        if self.outcome != "cancelled" and self.reason is not None:
            raise ValueError("Only cancelled settling may carry a reason.")
        object.__setattr__(self, "output", freeze(self.output))


@dataclass(frozen=True, slots=True)
class InvocationFailed:
    kind: ClassVar[str] = "invocation.failed"
    error: RuntimeErrorInfo


@dataclass(frozen=True, slots=True)
class InvocationCancelled:
    kind: ClassVar[str] = "invocation.cancelled"
    reason: str | None


@dataclass(frozen=True, slots=True)
class CancellationRequested:
    kind: ClassVar[str] = "invocation.cancellation_requested"
    reason: str | None
    origin: DurableValue

    def __post_init__(self):
        object.__setattr__(self, 'origin', freeze(self.origin))
        if (not isinstance(self.origin, Mapping) or set(self.origin) != {
                'session_id', 'invocation_id', 'call_id', 'reason_digest'}
                or any(not isinstance(v, str) or not v.strip() for v in self.origin.values())):
            raise ValueError('Invalid cancellation origin.')
        digest = self.origin['reason_digest']
        if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('Invalid cancellation reason digest.')
        if self.reason is not None and not isinstance(self.reason, str):
            raise ValueError('Cancellation reason must be a string or None.')


@dataclass(frozen=True, slots=True)
class ChildCompacted:
    kind: ClassVar[str] = "child_invocation.compacted"
    parent_session_id: str
    parent_invocation_id: str
    creation_id: str
    unit_index: int


@dataclass(frozen=True, slots=True)
class NodeStarted:
    kind: ClassVar[str] = "node_occurrence.started"
    occurrence_id: str
    input: DurableValue = None

    def __post_init__(self):
        object.__setattr__(self, "input", freeze(self.input))


@dataclass(frozen=True, slots=True)
class OperatorCallStarted:
    kind: ClassVar[str] = "operator_call.started"
    call_id: str
    occurrence_id: str
    operator_id: str
    unit_index: int
    input: DurableValue
    queue_duration_ns: int = 0
    retry_attempt: int = 0
    deadline_at_us: int | None = None

    def __post_init__(self) -> None:
        if type(self.retry_attempt) is not int or self.retry_attempt < 0:
            raise ValueError("retry_attempt must be nonnegative.")
        if self.unit_index < 0:
            raise ValueError("Operator Call unit_index cannot be negative.")
        if self.deadline_at_us is not None and (type(self.deadline_at_us) is not int or self.deadline_at_us < 0):
            raise ValueError("deadline_at_us must be a nonnegative integer or None.")
        object.__setattr__(self, "input", freeze(self.input))


@dataclass(frozen=True, slots=True)
class CommandInvoked:
    """A durable non-suspending Command nested under an Operator unit."""
    kind: ClassVar[str] = "command.invoked"
    occurrence_id: str
    call_id: str
    parent_call_id: str
    unit_index: int
    key: str
    operator_id: str
    input: DurableValue
    deadline_at_us: int | None = None

    def __post_init__(self):
        object.__setattr__(self, "input", freeze(self.input))
        if not all(isinstance(value, str) and value.strip() for value in
                   (self.occurrence_id, self.call_id, self.parent_call_id, self.key, self.operator_id)):
            raise ValueError("Nested Command identities must be nonempty.")
        if not self.call_id.startswith("inline:"):
            raise ValueError("Nested Command call_id requires the inline namespace.")
        if type(self.unit_index) is not int or self.unit_index < 0:
            raise ValueError("Nested Command unit_index must be nonnegative.")
        if self.deadline_at_us is not None and (type(self.deadline_at_us) is not int or self.deadline_at_us < 0):
            raise ValueError("Nested Command deadline must be nonnegative.")


@dataclass(frozen=True, slots=True)
class CommandReturned:
    kind: ClassVar[str] = "command.returned"
    occurrence_id: str
    call_id: str
    output: DurableValue

    def __post_init__(self):
        if not all(isinstance(value, str) and value.strip() for value in (self.occurrence_id, self.call_id)):
            raise ValueError("Nested Command identities must be nonempty.")
        object.__setattr__(self, "output", freeze(self.output))


@dataclass(frozen=True, slots=True)
class CommandsPending:
    """Finish a dispatch pass; suspend only if every unfinished unit is waiting."""
    kind: ClassVar[str] = 'command.pending'
    occurrence_id: str


@dataclass(frozen=True, slots=True)
class CommandRetryStarted:
    """Retry one effect under its original operation identity and receipt."""
    kind: ClassVar[str] = 'command.retry_started'
    call_id: str
    deadline_at_us: int | None = None

    def __post_init__(self):
        if self.deadline_at_us is not None and (type(self.deadline_at_us) is not int or self.deadline_at_us < 0):
            raise ValueError("deadline_at_us must be a nonnegative integer or None.")


@dataclass(frozen=True, slots=True)
class OperatorCallCompleted:
    kind: ClassVar[str] = "operator_call.completed"
    call_id: str
    output: DurableValue
    execution_duration_ns: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "output", freeze(self.output))


@dataclass(frozen=True, slots=True)
class OperatorCallFailed:
    kind: ClassVar[str] = "operator_call.failed"
    call_id: str
    error: RuntimeErrorInfo
    execution_duration_ns: int = 0
    retry_at_us: int | None = None

    def __post_init__(self):
        if self.retry_at_us is not None and (type(self.retry_at_us) is not int or self.retry_at_us < 0):
            raise ValueError("retry_at_us must be nonnegative or None.")


@dataclass(frozen=True, slots=True)
class GraphPauseRequested:
    kind: ClassVar[str] = "graph.pause_requested"


@dataclass(frozen=True, slots=True)
class GraphPaused:
    kind: ClassVar[str] = "graph.paused"


@dataclass(frozen=True, slots=True)
class GraphResumed:
    kind: ClassVar[str] = "graph.resumed"


@dataclass(frozen=True, slots=True)
class WaitRequested:
    kind: ClassVar[str] = "node_occurrence.waiting"
    occurrence_id: str
    wait_id: str
    request: DurableValue
    wait_kind: str = "external"

    def __post_init__(self) -> None:
        object.__setattr__(self, "request", freeze(self.request))


@dataclass(frozen=True, slots=True)
class CommandAwakened:
    kind: ClassVar[str] = "command.awakened"
    wait_id: str
    output: DurableValue
    message_ids: tuple[str, ...] = ()

    def __post_init__(self):
        object.__setattr__(self, "output", freeze(self.output))
        if not self.wait_id or len(set(self.message_ids)) != len(self.message_ids):
            raise ValueError("Invalid command awakening.")


@dataclass(frozen=True, slots=True)
class WaitResumed:
    kind: ClassVar[str] = "wait.resumed"
    wait_id: str
    response: DurableValue
    origin: DurableValue = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "response", freeze(self.response))
        object.__setattr__(self, "origin", freeze(self.origin))
        if self.origin is not None:
            if not isinstance(self.origin, Mapping) or set(self.origin) != {'session_id', 'invocation_id', 'call_id', 'response_digest'} or any(
                not isinstance(v, str) or not v.strip() for v in self.origin.values()
            ):
                raise ValueError("Invalid Resume origin.")
            digest = self.origin['response_digest']
            if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
                raise ValueError("Invalid Resume response digest.")


@dataclass(frozen=True, slots=True)
class ResumeReceiptReleased:
    kind: ClassVar[str] = "resume_receipt.released"
    call_id: str
    caller_sequence: int

    def __post_init__(self) -> None:
        if type(self.caller_sequence) is not int or self.caller_sequence < 1:
            raise ValueError("Resume receipt release requires a positive caller sequence.")


@dataclass(frozen=True, slots=True)
class RecoveryPrepared:
    kind: ClassVar[str] = "recovery.prepared"
    request_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class InvocationReopened:
    kind: ClassVar[str] = "invocation.reopened"
    request_id: str
    previous_status: str
    recovery_count: int


@dataclass(frozen=True, slots=True)
class RecoveryApplied:
    kind: ClassVar[str] = "recovery.applied"
    recovered_occurrence_ids: tuple[str, ...] = ()
    lost_call_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ChildUnitSpec:
    """Stable identity and durable input for one planned Child unit."""

    unit_index: int
    child_session_id: str
    child_invocation_id: str
    input: DurableValue

    def __post_init__(self) -> None:
        if (
            not isinstance(self.unit_index, int)
            or isinstance(self.unit_index, bool)
            or self.unit_index < 0
        ):
            raise ValueError("Child unit_index must be a non-negative integer.")
        if not all(
            isinstance(value, str) and value.strip()
            for value in (self.child_session_id, self.child_invocation_id)
        ):
            raise ValueError("Child unit identities cannot be empty.")
        object.__setattr__(self, "input", freeze(self.input))


@dataclass(frozen=True, slots=True)
class ChildInvocationPlanned:
    kind: ClassVar[str] = "child_invocation.planned"
    creation_id: str
    parent_occurrence_id: str
    entry_node_id: str
    workflow_id: str
    workflow_revision_id: str
    units: tuple[ChildUnitSpec, ...]

    def __post_init__(self) -> None:
        if not all(
            isinstance(value, str) and value.strip()
            for value in (
                self.creation_id,
                self.parent_occurrence_id,
                self.workflow_id,
                self.workflow_revision_id,
            )
        ):
            raise ValueError("Child Invocation plan fields cannot be empty.")
        if not isinstance(self.units, tuple) or not self.units:
            raise ValueError("Child Invocation plan units cannot be empty.")
        if not all(isinstance(unit, ChildUnitSpec) for unit in self.units):
            raise TypeError("Child Invocation plan units must be ChildUnitSpec values.")
        indexes = tuple(unit.unit_index for unit in self.units)
        if indexes != tuple(range(len(self.units))):
            raise ValueError("Child Invocation plan unit indexes must be ordered from zero.")
        session_ids = {unit.child_session_id for unit in self.units}
        invocation_ids = {unit.child_invocation_id for unit in self.units}
        if len(session_ids) != len(self.units) or len(invocation_ids) != len(self.units):
            raise ValueError("Child Invocation plan identities must be unique.")


@dataclass(frozen=True, slots=True)
class ChildInvocationPhaseChanged:
    kind: ClassVar[str] = "child_invocation.phase_changed"
    creation_id: str
    unit_index: int
    phase: Literal["opened", "accepted", "terminal", "abandoned"]

    def __post_init__(self) -> None:
        if not isinstance(self.creation_id, str) or not self.creation_id.strip():
            raise ValueError("Child Invocation creation_id cannot be empty.")
        if (
            not isinstance(self.unit_index, int)
            or isinstance(self.unit_index, bool)
            or self.unit_index < 0
        ):
            raise ValueError("Child unit_index must be a non-negative integer.")
        if self.phase not in {"opened", "accepted", "terminal", "abandoned"}:
            raise ValueError(f"Unknown Child Invocation phase {self.phase!r}.")


@dataclass(frozen=True, slots=True)
class NodeCompleted:
    kind: ClassVar[str] = "node_occurrence.completed"
    occurrence_id: str
    output: DurableValue
    metrics: DurableValue = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "output", freeze(self.output))
        object.__setattr__(self, "metrics", freeze(self.metrics))


@dataclass(frozen=True, slots=True)
class NodeFailed:
    kind: ClassVar[str] = "node_occurrence.failed"
    occurrence_id: str
    error: RuntimeErrorInfo


@dataclass(frozen=True, slots=True)
class InputMapped:
    kind: ClassVar[str] = "input.mapped"
    occurrence_id: str
    mapped_input: DurableValue
    duration_ns: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "mapped_input", freeze(self.mapped_input))


@dataclass(frozen=True, slots=True)
class CapabilityResolved:
    kind: ClassVar[str] = "capability.resolved"
    occurrence_id: str
    capability_id: str
    operator_id: str
    duration_ns: int
    unit_index: int = 0


@dataclass(frozen=True, slots=True)
class Aggregated:
    kind: ClassVar[str] = "node.aggregated"
    occurrence_id: str
    output: DurableValue
    duration_ns: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "output", freeze(self.output))


@dataclass(frozen=True, slots=True)
class OutputBound:
    kind: ClassVar[str] = "output.bound"
    occurrence_id: str
    patch: ContextPatch
    duration_ns: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "patch", _freeze_patch(self.patch))


@dataclass(frozen=True, slots=True)
class EdgeConditionResult:
    edge_id: str
    selected: bool
    duration_ns: int

    def __post_init__(self) -> None:
        if not isinstance(self.edge_id, str) or not self.edge_id.strip():
            raise ValueError("Condition edge_id must be a non-empty string.")
        if type(self.selected) is not bool:
            raise TypeError("Condition selected must be a bool.")
        _duration(self.duration_ns)


@dataclass(frozen=True, slots=True)
class RoutingResolved:
    kind: ClassVar[str] = "routing.resolved"
    occurrence_id: str
    source_status: Literal["complete", "error"]
    conditions: tuple[EdgeConditionResult, ...]
    duration_ns: int


@dataclass(frozen=True, slots=True)
class NodeFaulted:
    kind: ClassVar[str] = "node.faulted"
    occurrence_id: str
    phase: str
    error: RuntimeErrorInfo
    duration_ns: int | None = None
    failed_unit_index: int | None = None


RuntimeEventPayload: TypeAlias = (
    InvocationForked
    | ForkInitialized
    | SignalInherited
    | GraphPauseRequested
    | GraphPaused
    | GraphResumed
    | InputMapped
    | CapabilityResolved
    | CommandRetryStarted
    | CommandsPending
    | CommandInvoked
    | CommandReturned
    | Aggregated
    | OutputBound
    | RoutingResolved
    | NodeFaulted
    | SessionOpened
    | InvocationStarted
    | InvocationSettling
    | ChildCompacted
    | InvocationCompleted
    | InvocationFailed
    | InvocationCancelled
    | NodeStarted
    | OperatorCallStarted
    | OperatorCallCompleted
    | OperatorCallFailed
    | CommandAwakened
    | WaitRequested
    | WaitResumed
    | SignalAccepted
    | SignalsReceived
    | SignalReceiptReleased
    | CancellationRequested
    | ResumeReceiptReleased
    | RecoveryPrepared
    | InvocationReopened
    | RecoveryApplied
    | ChildInvocationPlanned
    | ChildInvocationPhaseChanged
    | NodeCompleted
    | NodeFailed
)

_PAYLOAD_TYPES = (
    ForkStateImported, ForkInitialized, SignalInherited,
    InvocationForked,
    GraphPauseRequested, GraphPaused, GraphResumed,
    InputMapped, CapabilityResolved, CommandRetryStarted, CommandsPending, CommandInvoked, CommandReturned, Aggregated, OutputBound, RoutingResolved, NodeFaulted,
    SessionOpened,
    InvocationStarted,
    InvocationSettling,
    ChildCompacted,
    InvocationCompleted,
    InvocationFailed,
    InvocationCancelled,
    NodeStarted,
    OperatorCallStarted,
    OperatorCallCompleted,
    OperatorCallFailed,
    CommandAwakened,
    WaitRequested,
    WaitResumed,
    SignalAccepted, SignalsReceived, SignalReceiptReleased,
    CancellationRequested,
    ResumeReceiptReleased,
    RecoveryPrepared, InvocationReopened,
    RecoveryApplied,
    ChildInvocationPlanned,
    ChildInvocationPhaseChanged,
    NodeCompleted,
    NodeFailed,
)


@dataclass(frozen=True, slots=True)
class RuntimeEvent:
    """One committed semantic boundary with at most one atomic StateDelta."""

    session_id: str
    sequence: int
    payload: RuntimeEventPayload
    invocation_id: str | None = None
    delta: StateDelta | None = None
    occurred_at_us: int = field(default_factory=unix_time_us)
    id: str = field(default_factory=lambda: str(uuid4()))
    schema_version: int = RUNTIME_EVENT_SCHEMA_VERSION

    def __post_init__(self) -> None:
        for name in ("session_id", "id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Runtime Event {name} must be a non-empty string.")
        for name in ("invocation_id",):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"Runtime Event {name} must be a non-empty string or None.")
        for name, minimum in (("sequence", 1), ("occurred_at_us", 0)):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
                raise ValueError(f"Runtime Event {name} is invalid.")
        if self.schema_version != RUNTIME_EVENT_SCHEMA_VERSION:
            raise ValueError("Unsupported Runtime Event schema.")
        validate_payload(self.payload)
        if isinstance(self.payload, InvocationForked) and ((type(self.payload) is InvocationForked and self.sequence != 1) or
                type(self.payload.source_sequence) is not int or self.payload.source_sequence < 1):
            raise ValueError('Fork initialization requires branch Sequence #1 and a positive source Sequence.')
        if self.delta is not None and not isinstance(self.delta, StateDelta):
            raise TypeError("Runtime Event delta must be StateDelta or None.")

    @property
    def event_name(self) -> str:
        return self.payload.kind

    def to_record(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version, "id": self.id,
            "session_id": self.session_id, "invocation_id": self.invocation_id,
            "sequence": self.sequence, "event_name": self.event_name,
            "payload": _payload_to_record(self.payload),
            "delta": self.delta.to_record() if self.delta is not None else None,
            "occurred_at_us": self.occurred_at_us,
        }

    @classmethod
    def from_record(cls, record: dict[str, object]) -> "RuntimeEvent":
        if not isinstance(record, dict):
            raise TypeError("Runtime Event record must be a mapping.")
        event = cls(
            session_id=_required_string(record, "session_id"),
            sequence=_required_integer(record, "sequence"),
            payload=_payload_from_record(_required_string(record, "event_name"), _required_mapping(record, "payload")),
            invocation_id=record.get("invocation_id"),
            delta=StateDelta.from_record(record["delta"]) if record.get("delta") is not None else None,
            occurred_at_us=_required_integer(record, "occurred_at_us"),
            id=_required_string(record, "id"),
            schema_version=_required_integer(record, "schema_version"),
        )
        if event.to_record() != record:
            raise TypeError("Runtime Event record contains missing, unknown or non-canonical fields.")
        return event


def _payload_to_record(payload: RuntimeEventPayload) -> dict[str, object]:
    if isinstance(payload, (GraphPauseRequested, GraphPaused, GraphResumed)):
        return {}
    if isinstance(payload, InvocationForked):
        return {item.name:_encode_payload_value(getattr(payload,item.name)) for item in fields(payload)}
    if isinstance(payload, (ForkInitialized, SignalInherited, RecoveryPrepared, InvocationReopened, ChildCompacted)):
        return {item.name: getattr(payload, item.name) for item in fields(payload)}
    if isinstance(payload, (InputMapped, CapabilityResolved, CommandRetryStarted, CommandsPending, CommandInvoked, CommandReturned, Aggregated, OutputBound, RoutingResolved, NodeFaulted, OperatorCallStarted, OperatorCallCompleted, OperatorCallFailed, InvocationStarted, NodeCompleted, NodeFailed, RecoveryApplied)):
        return {item.name: _encode_payload_value(getattr(payload, item.name)) for item in fields(payload)}
    if isinstance(payload, SessionOpened):
        return {
            "context": thaw(payload.context),
        }
    if isinstance(payload, InvocationSettling):
        return {"outcome": payload.outcome, "output": thaw(payload.output),
                "error": _error_to_record(payload.error) if payload.error is not None else None, "reason": payload.reason}
    if isinstance(payload, InvocationCompleted):
        return {
            "output": thaw(payload.output),
        }
    if isinstance(payload, InvocationFailed):
        return {"error": _error_to_record(payload.error)}
    if isinstance(payload, InvocationCancelled):
        return {
            "reason": payload.reason,
        }
    if isinstance(payload, NodeStarted):
        return {"occurrence_id": payload.occurrence_id, "input": thaw(payload.input)}
    if isinstance(payload, CommandAwakened):
        return {"wait_id": payload.wait_id, "output": thaw(payload.output), "message_ids": list(payload.message_ids)}
    if isinstance(payload, WaitRequested):
        return {
            "occurrence_id": payload.occurrence_id,
            "wait_id": payload.wait_id,
            "request": thaw(payload.request),
            "wait_kind": payload.wait_kind,
        }
    if isinstance(payload, SignalAccepted):
        return {'message_id': payload.message_id, 'endpoint': payload.endpoint, 'payload': thaw(payload.payload),
            'size_bytes': payload.size_bytes, 'origin': thaw(payload.origin), 'external': thaw(payload.external)}
    if isinstance(payload, SignalsReceived):
        return {'call_id': payload.call_id, 'message_ids': list(payload.message_ids)}
    if isinstance(payload, SignalReceiptReleased):
        return {'call_id': payload.call_id, 'caller_sequence': payload.caller_sequence}
    if isinstance(payload, CancellationRequested):
        return {'reason': payload.reason, 'origin': thaw(payload.origin)}
    if isinstance(payload, ResumeReceiptReleased):
        return {"call_id": payload.call_id, "caller_sequence": payload.caller_sequence}
    if isinstance(payload, WaitResumed):
        return {"wait_id": payload.wait_id, "response": thaw(payload.response), "origin": thaw(payload.origin)}
    if isinstance(payload, ChildInvocationPlanned):
        return {
            "creation_id": payload.creation_id,
            "parent_occurrence_id": payload.parent_occurrence_id,
            "workflow_id": payload.workflow_id,
            "workflow_revision_id": payload.workflow_revision_id,
            "entry_node_id": payload.entry_node_id,
            "units": [
                {
                    "unit_index": unit.unit_index,
                    "child_session_id": unit.child_session_id,
                    "child_invocation_id": unit.child_invocation_id,
                    "input": thaw(unit.input),
                }
                for unit in payload.units
            ],
        }
    if isinstance(payload, ChildInvocationPhaseChanged):
        return {
            "creation_id": payload.creation_id,
            "unit_index": payload.unit_index,
            "phase": payload.phase,
        }

    raise TypeError(f"Unsupported Runtime Event payload: {type(payload).__name__}.")


def _payload_from_record(
    event_name: str, record: dict[str, object]
) -> RuntimeEventPayload:
    for cls in (GraphPauseRequested, GraphPaused, GraphResumed):
        if event_name == cls.kind:
            if record:
                raise TypeError("Graph control payload must be empty.")
            return cls()
    for cls in (InputMapped, CapabilityResolved, CommandRetryStarted, CommandsPending, CommandInvoked, CommandReturned, Aggregated, OutputBound, RoutingResolved, NodeFaulted, OperatorCallStarted, OperatorCallCompleted, OperatorCallFailed, InvocationStarted, NodeCompleted, NodeFailed, RecoveryApplied):
        if event_name == cls.kind:
            values = dict(record)
            if "error" in values:
                values["error"] = _error_from_record(values["error"])
            if "patch" in values:
                values["patch"] = _patch_from_record(values["patch"])
            for key in ("recovered_occurrence_ids", "lost_call_ids"):
                if key in values:
                    values[key] = tuple(values[key])
            if "conditions" in values:
                values["conditions"] = tuple(EdgeConditionResult(**item) for item in values["conditions"])
            return cls(**values)
    for cls in (InvocationForked, ForkStateImported, ForkInitialized, SignalInherited, RecoveryPrepared, InvocationReopened):
        if event_name == cls.kind:
            return cls(**record)
    if event_name == ChildCompacted.kind:
        return ChildCompacted(_required_string(record, "parent_session_id"),
            _required_string(record, "parent_invocation_id"), _required_string(record, "creation_id"),
            _required_value(record, "unit_index"))
    if event_name == SessionOpened.kind:
        return SessionOpened(
            _required_value(record, "context"),  # type: ignore[arg-type]
        )
    if event_name == InvocationSettling.kind:
        return InvocationSettling(_required_value(record, "outcome"), _required_value(record, "output"),
                                  (_error_from_record(record["error"]) if record.get("error") is not None else None), (_required_string(record, "reason") if record.get("reason") is not None else None))
    if event_name == InvocationCompleted.kind:
        return InvocationCompleted(_required_value(record, "output"))  # type: ignore[arg-type]
    if event_name == InvocationFailed.kind:
        error = record.get("error")
        if not isinstance(error, dict):
            raise TypeError("Invocation failed payload requires an error mapping.")
        return InvocationFailed(_error_from_record(error))
    if event_name == InvocationCancelled.kind:
        return InvocationCancelled(
            _required_string(record, "reason")
            if record.get("reason") is not None
            else None,
        )
    if event_name == NodeStarted.kind:
        return NodeStarted(_required_string(record, "occurrence_id"), _required_value(record, "input"))
    if event_name == CommandAwakened.kind:
        return CommandAwakened(record["wait_id"], record["output"], tuple(record["message_ids"]))
    if event_name == WaitRequested.kind:
        return WaitRequested(
            _required_string(record, "occurrence_id"),
            _required_string(record, "wait_id"),
            _required_value(record, "request"),
            _required_string(record, "wait_kind"),
        )
    if event_name == SignalAccepted.kind:
        return SignalAccepted(record['message_id'], record['endpoint'], record['payload'], record['size_bytes'], record['origin'], record['external'])
    if event_name == SignalsReceived.kind:
        return SignalsReceived(record['call_id'], tuple(record['message_ids']))
    if event_name == SignalReceiptReleased.kind:
        return SignalReceiptReleased(record['call_id'], record['caller_sequence'])
    if event_name == CancellationRequested.kind:
        return CancellationRequested(record.get('reason'), record.get('origin'))
    if event_name == ResumeReceiptReleased.kind:
        return ResumeReceiptReleased(_required_string(record, "call_id"), _required_integer(record, "caller_sequence"))
    if event_name == WaitResumed.kind:
        return WaitResumed(
            _required_string(record, "wait_id"),
            _required_value(record, "response"),
            record.get("origin"),
        )
    if event_name == ChildInvocationPlanned.kind:
        return ChildInvocationPlanned(
            _required_string(record, "creation_id"),
            _required_string(record, "parent_occurrence_id"),
            _required_string(record, "entry_node_id"),
            _required_string(record, "workflow_id"),
            _required_string(record, "workflow_revision_id"),
            tuple(
                ChildUnitSpec(
                    _required_integer(item, "unit_index"),
                    _required_string(item, "child_session_id"),
                    _required_string(item, "child_invocation_id"),
                    _required_value(item, "input"),
                )
                for item in _required_list(record, "units")
            ),
        )
    if event_name == ChildInvocationPhaseChanged.kind:
        phase = _required_string(record, "phase")
        if phase not in {"opened", "accepted", "terminal", "abandoned"}:
            raise ValueError(f"Unknown Child Invocation phase {phase!r}.")
        return ChildInvocationPhaseChanged(
            _required_string(record, "creation_id"),
            _required_integer(record, "unit_index"),
            phase,  # type: ignore[arg-type]
        )
    raise ValueError(f"Unknown Runtime Event type {event_name!r}.")


def _error_to_record(error: RuntimeErrorInfo) -> dict[str, object]:
    return {
        key: value
        for key, value in {
            "type": error.type,
            "message": error.message,
            "code": error.code,
            "phase": error.phase,
            "cause": error.cause,
        }.items()
        if value is not None
    }


def _error_from_record(value: dict[str, object]) -> RuntimeErrorInfo:
    error_type = value.get("type")
    message = value.get("message")
    if not isinstance(error_type, str) or not isinstance(message, str):
        raise TypeError("Runtime error type and message must be strings.")
    optional_strings: dict[str, str | None] = {}
    for name in ("code", "phase", "cause"):
        item = value.get(name)
        if item is not None and not isinstance(item, str):
            raise TypeError(f"Runtime error {name} must be a string or None.")
        optional_strings[name] = item
    return RuntimeErrorInfo(
        error_type,
        message,
        optional_strings["code"],
        optional_strings["phase"],
        optional_strings["cause"],
    )


def _required_string(record: dict[str, object], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Runtime Event {key} must be a string.")
    return value


def _required_integer(record: dict[str, object], key: str) -> int:
    value = record.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Runtime Event {key} must be an integer.")
    return value


def _required_mapping(
    record: dict[str, object], key: str
) -> dict[str, object]:
    value = record.get(key)
    if not isinstance(value, dict):
        raise TypeError(f"Runtime Event {key} must be a mapping.")
    return value


def _required_list(record: dict[str, object], key: str) -> list[dict[str, object]]:
    value = record.get(key, [])
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise TypeError(f"Runtime Event {key} must be a list of mappings.")
    return value


def _required_value(record: dict[str, object], key: str) -> object:
    if key not in record:
        raise KeyError(f"Runtime Event payload requires {key}.")
    return record[key]


def _freeze_patch(value: ContextPatch) -> ContextPatch:
    if not isinstance(value, ContextPatch):
        raise TypeError("Node completion patch must be ContextPatch.")
    return ContextPatch(
        invocation=tuple(
            ContextOperation(item.operation, item.path, freeze(item.value))
            for item in value.invocation
        ),
        session=tuple(
            ContextOperation(item.operation, item.path, freeze(item.value))
            for item in value.session
        ),
    )


def _patch_to_record(value: ContextPatch) -> dict[str, object]:
    def encode(item: ContextOperation) -> dict[str, object]:
        return {
            "operation": item.operation,
            "path": list(item.path),
            "value": thaw(item.value),
        }

    return {
        "invocation": [encode(item) for item in value.invocation],
        "session": [encode(item) for item in value.session],
    }


def _patch_from_record(value: object) -> ContextPatch:
    if not isinstance(value, dict):
        raise TypeError("Context Patch record must be a mapping.")

    def decode(item: object) -> ContextOperation:
        if not isinstance(item, dict):
            raise TypeError("Context operation record must be a mapping.")
        operation = item.get("operation")
        if not isinstance(operation, str):
            raise TypeError("Context operation must be a string.")
        path = item.get("path")
        if not isinstance(path, list) or not all(
            isinstance(part, str) for part in path
        ):
            raise TypeError("Context operation path must be a list of strings.")
        return ContextOperation(
            operation,  # type: ignore[arg-type]
            tuple(path),
            freeze(item.get("value")),
        )

    invocation = value.get("invocation", [])
    session = value.get("session", [])
    if not isinstance(invocation, list) or not isinstance(session, list):
        raise TypeError("Context Patch sections must be lists.")
    return ContextPatch(
        invocation=tuple(decode(item) for item in invocation),
        session=tuple(decode(item) for item in session),
    )


def _encode_payload_value(value):
    if isinstance(value, RuntimeErrorInfo):
        return _error_to_record(value)
    if isinstance(value, ContextPatch):
        return _patch_to_record(value)
    if isinstance(value, EdgeConditionResult):
        return {item.name: getattr(value, item.name) for item in fields(value)}
    if isinstance(value, tuple):
        return [_encode_payload_value(item) for item in value]
    return thaw(value)


def _duration(value: object) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError("Duration must be a non-negative integer.")


def validate_payload(payload: RuntimeEventPayload) -> None:
    """Validate small event-local data without traversing the Runtime State."""
    if isinstance(payload, InvocationForked):
        if type(payload.initialization_events) is not int or payload.initialization_events < 1:
            raise ValueError('Fork initialization requires a positive Event count.')
        if not isinstance(payload.source_call_ids,Mapping) or not isinstance(payload.inherited_occurrences,Mapping):
            raise TypeError('Fork provenance must contain mappings.')
    if isinstance(payload,ForkInitialized) and (type(payload.session_count) is not int or payload.session_count < 2):
        raise ValueError('A graph Fork boundary requires at least two Sessions.')
    if isinstance(payload, (RecoveryPrepared, InvocationReopened)):
        if not isinstance(payload.request_id, str) or not payload.request_id.strip():
            raise ValueError('Recovery requires a request identity.')
        status = payload.reason if isinstance(payload, RecoveryPrepared) else payload.previous_status
        if status not in {'failed', 'cancelled'}:
            raise ValueError('Reopening requires a failed or cancelled outcome.')
        if isinstance(payload, InvocationReopened) and (type(payload.recovery_count) is not int or payload.recovery_count < 1):
            raise ValueError('Recovery count must be a positive integer.')
    if not isinstance(payload, _PAYLOAD_TYPES):
        raise TypeError("Unsupported Runtime Event payload.")
    for item in fields(payload):
        value = getattr(payload, item.name)
        if item.name.endswith("_id"):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{item.name} must be a non-empty string.")
        if item.name.endswith("duration_ns") and value is not None:
            _duration(value)
        if item.name == "error" and not (isinstance(payload, InvocationSettling) and value is None) and not isinstance(value, RuntimeErrorInfo):
            raise TypeError("Event error must be RuntimeErrorInfo.")
    if isinstance(payload, ChildCompacted):
        _duration(payload.unit_index)
    if isinstance(payload, OperatorCallStarted):
        _duration(payload.unit_index)
    if isinstance(payload, NodeFaulted) and payload.failed_unit_index is not None:
        _duration(payload.failed_unit_index)
    if isinstance(payload, RoutingResolved):
        if payload.source_status not in {"complete", "error"}:
            raise ValueError("Invalid routing source status.")
        if not isinstance(payload.conditions, tuple) or not all(isinstance(item, EdgeConditionResult) for item in payload.conditions):
            raise TypeError("Routing conditions must be a tuple of EdgeConditionResult.")
        if len({item.edge_id for item in payload.conditions}) != len(payload.conditions):
            raise ValueError("Routing conditions must have unique edge identities.")
    if isinstance(payload, NodeFaulted) and payload.phase not in {
        "input_mapping", "capability_resolution", "operator", "aggregation",
        "output_binding", "condition", "validation",
    }:
        raise ValueError("Invalid Node fault phase.")
    if isinstance(payload, RecoveryApplied):
        for values in (payload.recovered_occurrence_ids, payload.lost_call_ids):
            if not isinstance(values, tuple) or not all(isinstance(value, str) and value for value in values):
                raise TypeError("Recovery identities must be a tuple of strings.")
            if len(set(values)) != len(values):
                raise ValueError("Recovery identities cannot repeat.")
