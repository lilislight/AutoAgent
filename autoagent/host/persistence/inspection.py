"""Read exact historical fields without installing a Runtime or hydrating its graph.

Resolve the last applicable ancestor, then apply changes to the requested JSON
subtree. Checkpoints are optional bases for historical reads.
"""

import json

from sqlalchemy import LargeBinary, cast, func, select

from autoagent.core.runtime.recovery_state import REMOVED, apply_record_value

from .codec import pointer as json_pointer
from .models import FormatError, InspectionError
from .reading import SourceReader, pointer_tokens
from .schema import meta
from .storage import SOURCES


_MISSING = object()
_SUMMARY_FIELDS = (
    "id", "workflow_id", "workflow_revision_id", "entry_node_id", "status",
    "control_state", "pending_outcome", "recovery_count", "last_recovery_id",
    "created_at_us", "started_at_us", "completed_at_us", "kind",
)


class ReadBudget:
    def __init__(self, config):
        self.remaining = config.inspection_read_bytes
        self.result_bytes = config.inspection_result_bytes
        self.scanned = 0
        self.scan_events = config.inspection_scan_events

    def consume(self, size):
        self.remaining -= size
        if self.remaining < 0:
            raise InspectionError("INSPECTION_LIMIT", "Historical JSON decode budget exceeded. Narrow --path or raise AUTOAGENT_INSPECTION_READ_BYTES.")

    def scan(self):
        self.scanned += 1
        if self.scanned > self.scan_events:
            raise InspectionError("INSPECTION_LIMIT", "Historical Event scan budget exceeded. Raise AUTOAGENT_INSPECTION_SCAN_EVENTS or retain a nearer Checkpoint.")

    def check_result(self, value):
        size = 0
        for part in json.JSONEncoder(ensure_ascii=False, allow_nan=False).iterencode(value):
            size += len(part.encode("utf-8"))
            if size > self.result_bytes:
                raise InspectionError("INSPECTION_LIMIT", "Historical value exceeds the result budget. Narrow --path or raise AUTOAGENT_INSPECTION_RESULT_BYTES; --output does not bypass this limit.")


class BoundedReader(SourceReader):
    """SourceReader with query-local limits checked before fetching JSON bodies."""

    @classmethod
    async def open(cls, storage, conn, kind, identity, budget, *, section='delta'):
        name, key, body = SOURCES[kind]
        table = meta.tables[name]
        column = table.c[section + '_text'] if kind == "runtime_event" else table.c[body]
        length = func.length(cast(column, LargeBinary)) if storage.sqlite else func.octet_length(column)
        size = await conn.scalar(select(length).where(table.c[key] == identity))
        budget.consume(size or 0)
        text = await conn.scalar(select(column).where(table.c[key] == identity))
        record = {section: json.loads(text) if text else None} if kind == "runtime_event" else json.loads(text)
        refs = meta.tables["artifact_refs"]
        where = [refs.c.owner_kind == kind, refs.c.owner_id == identity]
        if kind == "runtime_event":
            prefix = '/' + section
            where.append((refs.c.path == prefix) | refs.c.path.startswith(prefix + '/', autoescape=True))
        references = {r.path: r.artifact_hash for r in (await conn.execute(
            select(refs.c.path, refs.c.artifact_hash).where(*where)))}
        reader = cls(storage, conn, record, references)
        reader.budget = budget
        return reader

    async def _read(self, value, refs, path, deep, loading):
        if "" in refs and refs[""] not in self.cache and deep != "present":
            from .codec import COMPRESSED_STATE

            artifacts = meta.tables["artifacts"]
            row = (await self.conn.execute(select(func.length(artifacts.c.body), artifacts.c.logical_bytes,
                                                   func.substr(artifacts.c.body, 1, 1))
                .where(artifacts.c.hash == refs[""]))).first()
            if row is None:
                raise FormatError("Missing Artifact.")
            self.budget.consume(max(row[0], row[1]) if row[2] == COMPRESSED_STATE else row[0])
            if not path and deep is True and row[1] > self.budget.result_bytes:
                raise InspectionError("INSPECTION_LIMIT", "Selected Artifact exceeds the result budget. Narrow --path or raise AUTOAGENT_INSPECTION_RESULT_BYTES.")
        return await super()._read(value, refs, path, deep, loading)


async def _optional(reader, path, *, pointer=None):
    try:
        return await reader.read_pointer(pointer, base=path)
    except (KeyError, IndexError, TypeError):
        return _MISSING


class StateInspection:
    def __init__(self, queries, config):
        self.queries, self.config = queries, config

    async def read(self, iid, *, sequence, scope=None, pointer=None, field=None):
        return await self._read(iid, sequence=sequence, scope=scope, pointer=pointer,
            field=field, budget=ReadBudget(self.config))

    async def load_context(self, iid, *, sequence, scope, pointer=None):
        """Materialize Context for execution without Inspect response/decode limits."""
        if scope not in ("session", "invocation"):
            raise ValueError("scope must be session or invocation.")
        return await self._read(iid, sequence=sequence, scope=scope, pointer=pointer, budget=None)

    async def _read(self, iid, *, sequence, budget, scope=None, pointer=None, field=None):
        if not isinstance(iid, str) or not iid.strip() or len(iid) > 4096:
            raise ValueError("Invocation ID must be nonempty and at most 4096 characters.")
        if type(sequence) is not int or not 1 <= sequence <= 9007199254740991:
            raise ValueError("sequence must be a positive Session Event sequence within the supported integer range.")
        if scope not in (None, "session", "invocation"):
            raise ValueError("scope must be session or invocation.")
        if field not in (None, 'output', 'error') or field is not None and scope is not None:
            raise ValueError("Select either Context scope or Invocation output/error.")
        if pointer is not None and scope is None and field is None:
            raise ValueError("A Context scope is required with a JSON Pointer.")
        pointer_tokens(pointer)
        q = self.queries
        events, invs, members = (meta.tables[n] for n in ("runtime_events", "invocations", "checkpoint_sessions"))
        async with q.view(invocation_id=iid) as (conn, _, _, frontier):
            inv = (await conn.execute(select(invs.c.session_id, invs.c.root_invocation_id,
                invs.c.parent_invocation_id).where(invs.c.invocation_id == iid))).first()
            if inv is None:
                return None
            target = (await conn.execute(select(events.c.event_id, events.c.event_name, events.c.occurred_at_us,
                events.c.state_digest.is_not(None).label('materialized'))
                .where(events.c.session_id == inv.session_id, events.c.invocation_id == iid,
                    events.c.sequence == sequence))).first()
            if target is None:
                raise ValueError("The requested persisted Event is unavailable in this Invocation; sequence is Session-scoped.")
            position = dict(session_id=inv.session_id, invocation_id=iid, sequence=sequence,
                event_id=target.event_id, event_name=target.event_name, occurred_at_us=target.occurred_at_us,
                sequence_scope="session", boundary="after")
            anchor = (await conn.execute(select(members.c.checkpoint_id, members.c.sequence)
                .where(members.c.session_id == inv.session_id, members.c.sequence <= sequence)
                .order_by(members.c.sequence.desc(), members.c.checkpoint_id).limit(1))).first()
            paths = {"context": ("invocation", field)} if field else {"context": (scope, "context")} if scope else {
                key: ("invocation", key) for key in _SUMMARY_FIELDS}
            if target.materialized and field and target.event_name in ('invocation.completed', 'invocation.failed'):
                reader = await self._reader(conn, 'runtime_event', target.event_id, budget, section='payload')
                resolved = {'context': await _optional(reader, ('payload', field), pointer=pointer)}
                sources, scanned = {'context': dict(kind='runtime_event', id=target.event_id, sequence=sequence)}, 0
            elif target.materialized and (anchor is None or anchor.sequence != sequence):
                resolved, sources, scanned = await self._materialized(conn, inv.session_id, iid, sequence,
                    paths, scope, pointer, budget)
            else:
                resolved, sources, scanned = await self._resolve(conn, inv.session_id, sequence, anchor, paths, budget, pointer)
            result = dict(position=position, view="durable")
            # The source position is fixed even if this store frontier advances.
            result["read"] = dict(frontier=frontier, scanned_events=scanned)
            if scope or field:
                value = resolved["context"]
                result.update(scope=scope, pointer=pointer or "", available=value is not _MISSING,
                    value=None if value is _MISSING else value, source=sources["context"])
                if field:
                    result['field'] = field
                if value is _MISSING:
                    result["reason"] = sources["context"].get("reason", "path_not_found")
                if budget is not None:
                    budget.check_result(result["value"])
                return result
            state = {k: v for k, v in resolved.items() if v is not _MISSING}
            if state.get("id") != iid:
                raise InspectionError("HISTORY_UNAVAILABLE", "Historical Invocation identity does not match the requested Event.")
            compacted = state.pop("kind", None) == "child_result"
            state["invocation_id"] = state.pop("id")
            state["revision_id"] = state.pop("workflow_revision_id")
            state.setdefault("control_state", "active")
            state.setdefault("pending_outcome", None)
            state.update(root_invocation_id=inv.root_invocation_id, parent_invocation_id=inv.parent_invocation_id,
                compacted=compacted)
            result.update(state=state, contexts={"session": dict(available=True),
                "invocation": dict(available=not compacted, **({"reason": "released"} if compacted else {}))})
            if budget is not None:
                budget.check_result(result)
            return result

    async def _materialized(self, conn, session_id, invocation_id, sequence, paths, scope, pointer, budget):
        from .recovery_state import HEADS, REMOVED, conversation_at, materialized_context, state_field

        position = await conn.scalar(select(HEADS.c.sequence).where(HEADS.c.session_id == session_id))
        business = position != sequence and scope == 'session' and pointer_tokens(pointer)[:1] == ('agent_conversation',)
        if position != sequence and not business:
            raise InspectionError('HISTORY_UNAVAILABLE', 'This position was recorded without a detailed Trace.')
        source = dict(kind='conversation' if business else 'runtime_state', sequence=sequence)
        values = {}
        for field, path in paths.items():
            kind = SourceReader if budget is None else BoundedReader
            if business:
                value = await conversation_at(self.queries.storage, conn, session_id, invocation_id, sequence,
                                              pointer_tokens(pointer)[1:], kind, budget)
            elif scope:
                value = await materialized_context(self.queries.storage, conn, session_id, path,
                                                    pointer_tokens(pointer), kind, budget)
            else:
                reader = await state_field(self.queries.storage, conn, session_id, path, reader_type=kind, budget=budget)
                value = await _optional(reader, (), pointer=pointer) if reader else _MISSING
            values[field] = _MISSING if value is REMOVED else value
        return values, dict.fromkeys(paths, source), 0

    async def _reader(self, conn, kind, identity, budget, *, section='delta'):
        if budget is None:
            return await SourceReader.open(self.queries.storage, conn, kind, identity)
        return await BoundedReader.open(self.queries.storage, conn, kind, identity, budget, section=section)

    async def _resolve(self, conn, sid, sequence, anchor, paths, budget, pointer):
        events = meta.tables["runtime_events"]
        remaining, values, sources = dict(paths), {}, {}
        changes = []
        tokens = pointer_tokens(pointer)
        if "context" in remaining:
            remaining["context"] += tokens

        def context_value(value):
            if value is not _MISSING:
                for path, change in reversed(changes):
                    apply_record_value(value, path, change)
            return value

        after = anchor.sequence if anchor else 0
        before, expected = sequence + 1, sequence
        scanned = 0
        while remaining and before - 1 > after:
            rows = (await conn.execute(select(events.c.event_id, events.c.sequence)
                .where(events.c.session_id == sid, events.c.sequence > after, events.c.sequence < before)
                .order_by(events.c.sequence.desc()).limit(
                    min(128, budget.scan_events - budget.scanned + 1) if budget is not None else 128))).all()
            if not rows:
                raise InspectionError("HISTORY_UNAVAILABLE", "Event history is incomplete and has no usable Checkpoint at this position.")
            for event in rows:
                if event.sequence != expected:
                    raise InspectionError("HISTORY_UNAVAILABLE", "A gap in the Session Event history prevents historical inspection.")
                expected -= 1
                scanned += 1
                if budget is not None:
                    budget.scan()
                reader = await self._reader(conn, "runtime_event", event.event_id, budget)
                if await reader.read(("delta",), deep=False) is not None:
                    ops = await reader.read(("delta", "operations"), deep=False)
                    for index in range(len(ops) - 1, -1, -1):
                        base = ("delta", "operations", index)
                        path = tuple(await reader.read((*base, "path")))
                        op = await reader.read((*base, "op"))
                        if op not in ("add", "replace", "remove") or not path:
                            raise FormatError("Unsupported historical State Operation.")
                        for key, wanted in tuple(remaining.items()):
                            comparison = tuple(map(str, path)) if key == "context" else path
                            if comparison == wanted[:len(path)]:
                                source = dict(kind="runtime_event", id=event.event_id, sequence=event.sequence)
                                if op == "remove":
                                    value = _MISSING
                                elif key == "context":
                                    value = context_value(await _optional(reader, (*base, "value"),
                                        pointer=json_pointer(wanted[len(path):])))
                                else:
                                    value = await _optional(reader, (*base, "value", *wanted[len(path):]))
                                if key == "context" and path == ("invocation",) and value is _MISSING:
                                    kind = await _optional(reader, (*base, "value", "kind"))
                                    if kind == "child_result":
                                        source["reason"] = "released"
                                values[key] = value
                                sources.setdefault(key, source)
                                del remaining[key]
                            elif key == "context" and wanted == comparison[:len(wanted)]:
                                relative = path[len(wanted):]
                                change = REMOVED if op == "remove" else await reader.read((*base, "value"))
                                changes.append((relative, change))
                                sources.setdefault(key, dict(kind="runtime_event", id=event.event_id,
                                                             sequence=event.sequence))
                # Readers and their decoded Artifact caches live for one Event only.
                del reader
                if not remaining:
                    return values, sources, scanned
            before = rows[-1].sequence
        if remaining and anchor:
            reader = await self._reader(conn, "checkpoint", anchor.checkpoint_id, budget)
            sessions = await reader.read(("sessions",), deep=False)
            member = None
            for index in range(len(sessions)):
                if await reader.read(("sessions", index, "session_id")) == sid:
                    member = ("sessions", index, "state")
                    break
            if member is None:
                raise FormatError("Checkpoint metadata references a missing Session member.")
            for key, wanted in remaining.items():
                if key == "context":
                    values[key] = context_value(await _optional(reader, (*member, *paths[key]), pointer=pointer))
                else:
                    values[key] = await _optional(reader, (*member, *wanted))
                sources.setdefault(key, dict(kind="checkpoint", id=anchor.checkpoint_id, sequence=anchor.sequence))
                if key == "context" and wanted[0] == "invocation" and values[key] is _MISSING:
                    kind = await _optional(reader, (*member, "invocation", "kind"))
                    if kind == "child_result":
                        sources[key]["reason"] = "released"
            return values, sources, scanned
        if remaining:
            raise InspectionError("HISTORY_UNAVAILABLE", "No historical initialization or usable Checkpoint is available.")
        return values, sources, scanned
