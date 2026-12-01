"""Sink interfaces for consuming captured Runtime Events."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from ..runtime.events import RuntimeEvent
from ..runtime.user_events import UserEvent

if TYPE_CHECKING:
    from ..runtime.operations import StateOperation
    from ..runtime.state import RuntimeState


class RuntimeEventSink(Protocol):
    """Persist or forward a captured Event outside Core ownership.

    Core awaits this boundary, so a slow sink applies Runtime backpressure.  Calls
    are ordered within one Session but may overlap across independent Sessions.
    Returning means acceptance under the sink's configured policy: a durable
    sink has committed it; a buffered sink owns an in-memory copy and can lose
    an uncommitted tail on process failure. Raising leaves the Event in
    Core for a later export attempt; therefore an implementation may receive the
    same Event id again after a partial external success and must accept it
    idempotently.  Long-term storage, retry scheduling and Outbox transactions
    remain external integration responsibilities.
    """

    async def append(self, event: RuntimeEvent) -> None:
        """Idempotently accept an Event under the configured persistence policy."""


class RuntimeStateSink(Protocol):
    """Accept a Runtime transition and its immutable candidate before publication.

    Native operations identify changed values. An Event may also include the
    replayable Delta when detailed recording is enabled.
    Ordering, acknowledgement and idempotency follow RuntimeEventSink.
    """

    async def append_state(self, event: RuntimeEvent, state: RuntimeState, previous: RuntimeState,
                           operations: tuple[StateOperation, ...]) -> None:
        """Idempotently accept the candidate associated with this Event."""


class UserEventSink(Protocol):
    """Persist or forward a User Event outside canonical Runtime State.

    Persistent User Events have their own Invocation-local sequence and idempotency key.
    A delivery failure must never roll back or rewrite canonical Workflow
    progress; the App records the first failure and stops that sink stream so a
    later Event cannot hide a persistence gap.

    Transient Events have persist=False and sequence=None. Deliver them to live
    consumers without storing them. A transient delivery failure cannot poison
    the persistent stream. Persistent acceptance precedes live publication under
    the sink's durability policy; slow live consumers must remain bounded.
    """

    async def append_user_event(self, event: UserEvent) -> None:
        """Accept one ordered User Event independently from Runtime Events."""


__all__ = ["RuntimeEventSink", "RuntimeStateSink", "UserEventSink"]
