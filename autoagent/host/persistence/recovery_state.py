"""SQL storage of current Runtime State, independent of detailed Event history."""

from dataclasses import dataclass, replace
from functools import lru_cache
import hashlib
import json

from sqlalchemy import delete, insert, literal, or_, select

from autoagent.core.runtime.recovery_state import CONVERSATION_JOURNAL, READY, REMOVED, StateRecords, apply_record_value, restore_state

from .codec import DOMAIN, canonical, canonical_text, state_artifact_body
from .models import ConflictError
from .reading import SourceReader
from .schema import meta


HEADS = meta.tables['runtime_state_heads']
RECORDS = meta.tables['runtime_state_records']
CHECKPOINT_RECORDS = meta.tables['checkpoint_recovery_records']
RECORD_COLUMNS = ('session_id', 'path', 'first_sequence', 'first_index', 'value_text', 'value_hash')


@dataclass(slots=True)
class PreparedState:
    sequence: int
    event_id: str
    schema_version: int
    reset: tuple[tuple[str, ...], ...]
    values: dict
    digest: str
    seed: bool
    advance: bool
    sparse: bool


@dataclass(slots=True)
class StateBatch:
    rows: list[dict]
    resets: list[tuple[str, str | None, str]]
    artifacts: dict[str, dict]
    count: int
    threshold: int
    size: int


def _storage_value(path, value, threshold, artifacts):
    if value is REMOVED:
        return None, None, 0
    metadata = path[0] == 'control' or path[:3] == ('invocation', 'signals', 'sources')
    text = canonical_text(value)
    logical = text.encode()
    packed = None
    history = path[:2] == CONVERSATION_JOURNAL or path[:3] == ('session', 'context', 'agent_conversation')
    if history and 1024 <= len(logical) < threshold:
        compressed = state_artifact_body(logical)
        # Leave space for the content hash and the extra Artifact row.
        if len(compressed) + 256 < len(logical):
            packed = compressed
    if metadata or (len(logical) < threshold and packed is None):
        return text, None, len(logical)
    digest = hashlib.sha256(DOMAIN + logical).hexdigest()
    if digest not in artifacts:
        kind = 'string' if isinstance(value, str) else 'array' if isinstance(value, list) else 'object'
        artifacts[digest] = dict(hash=digest, value_type=kind, logical_bytes=len(logical),
                                 body=packed if packed is not None else state_artifact_body(logical))
    return None, digest, 0


def prepare_state(state: StateRecords) -> PreparedState:
    """Fingerprint the logical changes once, independent of their SQL encoding."""
    values = state.rendered_values()
    logical = [state.schema_version, state.seed, state.advance, state.sparse, state.reset,
               [([*path],) if value is REMOVED else (path, value) for path, value in values.items()]]
    digest = hashlib.sha256(canonical(logical)).hexdigest()
    return PreparedState(state.sequence, state.event_id, state.schema_version, state.reset,
                         values, digest, state.seed, state.advance, state.sparse)


def _fold_overlay(parts, path, value):
    # An entity written in this batch can absorb later field updates. A field
    # of an older entity stays an independent row and requires no SQL read.
    if not 5 <= len(path) <= 6 or path[:2] != ('invocation', 'scheduler'):
        return False
    parent = path[:4]
    if path[2] not in ('occurrences', 'operator_calls') or parent not in parts:
        return False
    sequence, index, root = parts[parent]
    updated = dict(root)
    if len(path) == 6:
        updated[path[4]] = {**root[path[4]], path[5]: value}
    else:
        updated[path[4]] = value
    parts[parent] = sequence, index, updated
    return True


def prepare_state_batch(positions, threshold):
    """Coalesce native State writes before packing any surviving large values."""
    pending, resets = {}, {}
    for sid, state in positions:
        parts = pending.setdefault(sid, {})
        removed = resets.setdefault(sid, set())
        for path in state.reset:
            if not any(
                    path[:end] in removed for end in range(1, len(path) + 1)):
                removed.add(path)
            if len(path) == 4 and path[:3] == READY:
                parts.pop(path, None)
            else:
                for old in tuple(parts):
                    if old[:len(path)] == path:
                        del parts[old]
        for index, (path, value) in enumerate(state.values.items()):
            if _fold_overlay(parts, path, value):
                continue
            previous = parts.get(path)
            sequence, ordinal = previous[:2] if previous is not None else (state.sequence, index)
            parts[path] = sequence, ordinal, value

    rows, packed, size = [], {}, 0
    for sid, parts in pending.items():
        for path, (sequence, index, value) in parts.items():
            text, digest, inline_bytes = _storage_value(path, value, threshold, packed)
            path_text = canonical_text(path)
            size += len(path_text.encode()) + inline_bytes
            rows.append(dict(session_id=sid, path=path_text, first_sequence=sequence,
                             first_index=index, value_text=text, value_hash=digest))
    size += sum(len(artifact['body']) for artifact in packed.values())
    scopes = []
    for sid, paths in resets.items():
        for path in paths:
            if not any(path[:end] in paths for end in range(1, len(path))):
                key = canonical_text(path)
                replaced_entity = (len(path) >= 4 and path in pending[sid]
                                   and path[2] in ('occurrences', 'operator_calls'))
                scopes.append((sid, None if replaced_entity else key, key[:-1] + ','))
    return StateBatch(rows, scopes, packed, len(positions), threshold, size)


async def write_states(storage, conn, positions, batch, *, discard=()):
    """Commit ordered positions with their coalesced State rows and Artifacts."""
    heads = {}
    sessions = {sid for sid, state in positions if state.advance}
    cache = storage._committing_recovery_heads
    if cache is not None:
        for sid in sessions:
            head = cache.get(sid) or storage.metadata_cache.get(('recovery_head', (sid,)))
            if head is not None:
                heads[sid] = head
    cold = list(sessions - heads.keys())
    for offset in range(0, len(cold), 500):
        rows = await conn.execute(select(HEADS).where(HEADS.c.session_id.in_(cold[offset:offset + 500])))
        heads.update((row.session_id, dict(row._mapping)) for row in rows)
    accepted = []
    changed = set()
    for sid, state in positions:
        if not state.advance:
            accepted.append((sid, state))
            continue
        current = heads.get(sid)
        if current and current['sequence'] == state.sequence and current['event_id'] == state.event_id:
            continue
        expected = current['sequence'] + 1 if current else 1
        if expected != state.sequence and not ((state.seed or state.sparse) and state.sequence > expected):
            raise ConflictError(f'Runtime recovery State expected position {expected}, got {state.sequence}.')
        heads[sid] = dict(session_id=sid, sequence=state.sequence, event_id=state.event_id,
                          schema_version=state.schema_version)
        accepted.append((sid, state))
        changed.add(sid)
    if not accepted:
        return
    if len(accepted) != batch.count:
        # A retry can include positions that already committed.
        batch = prepare_state_batch(accepted, batch.threshold)
    await storage.upsert(conn, HEADS.name, [heads[sid] for sid in changed])
    for start in range(0, len(batch.resets), 150):
        await conn.execute(delete(RECORDS).where(or_(*(
            (RECORDS.c.session_id == sid) & _record_scope(conn, key, prefix)
            for sid, key, prefix in batch.resets[start:start + 150]))))

    discard = _retained_scopes(discard)
    rows = [row for row in batch.rows if not row['path'].startswith(discard.get(row['session_id'], ()))]
    needed = {digest: batch.artifacts[digest] for row in rows if (digest := row['value_hash']) is not None}
    storage.recovery_artifact_bytes += await storage.write_state_artifacts(conn, needed)
    for offset in range(0, len(rows), 150):
        chunk = rows[offset:offset + 150]
        await conn.exec_driver_sql(_upsert_records(storage.sqlite, len(chunk)),
            tuple(row[key] for row in chunk for key in RECORD_COLUMNS))
    if cache is not None:
        cache.update((sid, heads[sid]) for sid in changed)


def _record_scope(conn, key, prefix):
    path = RECORDS.c.path if conn.dialect.name == 'sqlite' else RECORDS.c.path.collate('C')
    # JSON path prefixes end with a comma. The following byte gives an
    # exclusive upper bound without escaping or walking every Session row.
    descendants = (path >= prefix) & (path < prefix[:-1] + '-')
    return descendants if key is None else or_(RECORDS.c.path == key, descendants)


@lru_cache(maxsize=32)
def _upsert_records(sqlite, count):
    width = len(RECORD_COLUMNS)
    tuples = ','.join('(' + ','.join('?' if sqlite else f'${index + column + 1}'
                                    for column in range(width)) + ')'
                      for index in range(0, count * width, width))
    distinct = 'IS NOT' if sqlite else 'IS DISTINCT FROM'
    return (f'INSERT INTO runtime_state_records ({",".join(RECORD_COLUMNS)}) VALUES {tuples}'
            ' ON CONFLICT (session_id, path) DO UPDATE SET'
            ' value_text = excluded.value_text, value_hash = excluded.value_hash'
            f' WHERE runtime_state_records.value_text {distinct} excluded.value_text'
            f' OR runtime_state_records.value_hash {distinct} excluded.value_hash')


async def read_state(storage, conn, session_id):
    """Restore the current State from the same reader snapshot as its head."""
    head = (await conn.execute(select(HEADS).where(HEADS.c.session_id == session_id))).mappings().first()
    if head is None:
        return None
    records = await _read_records(storage, conn, session_id, or_(
        RECORDS.c.path.startswith('["session"', autoescape=True),
        RECORDS.c.path.startswith('["invocation"', autoescape=True)))
    return restore_state(records,
        sequence=head['sequence'], event_id=head['event_id'], schema_version=head['schema_version'])


async def read_committed_state(storage, conn, session_id, sequence):
    """Reattach acknowledged Call results and rebase over observation-only Events."""
    from autoagent.core.runtime.events import _error_from_record
    from autoagent.core.runtime.state import ChildResult, OperatorCallState, _call_from_record, runtime_mapping
    from autoagent.core.runtime.values import freeze

    state = await read_state(storage, conn, session_id)
    if state is None or state.sequence > sequence:
        return state
    events = meta.tables['runtime_events']
    if state.sequence < sequence:
        latest = (await conn.execute(select(events.c.event_id, events.c.occurred_at_us)
            .where(events.c.session_id == session_id, events.c.sequence == sequence))).first()
        if latest is None:
            raise ConflictError('The latest Runtime Event is missing.')
        state = replace(state, sequence=sequence, last_event_id=latest.event_id,
                        session=replace(state.session, updated_at_us=latest.occurred_at_us))
    invocation = state.invocation
    if invocation is None or isinstance(invocation, ChildResult) or invocation.terminal or invocation.stopping:
        return state
    scheduler = invocation.scheduler
    active = {oid: occurrence for oid, occurrence in scheduler.occurrences.items()
              if occurrence.status in ('running', 'waiting') and occurrence.started_sequence is not None}
    if not active:
        return state

    prefix = canonical_text(('retained', invocation.id, 'operator'))[:-1] + ','
    saved = await _read_records(storage, conn, session_id, _record_scope(conn, None, prefix))
    results, mapped = {}, {}
    for path, value in saved:
        if path[3] not in active:
            continue
        if path[4] == 'mapped_input':
            mapped[path[3]] = value
        else:
            results[path[5]] = _call_from_record(value)

    from sqlalchemy import JSON, cast, type_coerce

    body = type_coerce(events.c.payload_text, JSON) if storage.sqlite else cast(events.c.payload_text, JSON)
    rows = (await conn.execute(select(events.c.event_id, events.c.event_name, events.c.occurred_at_us,
        events.c.payload_text, body['call_id'].as_string().label('call_id')).where(
            events.c.session_id == session_id, events.c.invocation_id == invocation.id,
            events.c.sequence >= min(item.started_sequence for item in active.values()),
            events.c.event_name.in_(('operator_call.started', 'operator_call.failed',
                                     'operator_call.completed', 'capability.resolved')))
        .order_by(events.c.sequence))).mappings()
    calls, bindings = {}, {}
    for row in rows:
        name, identity = row['event_name'], row['call_id']
        if name in ('operator_call.started', 'capability.resolved'):
            payload = json.loads(row['payload_text'])
            oid = payload['occurrence_id']
            if oid not in active or payload['operator_id'].startswith('system_command:'):
                continue
            if name == 'capability.resolved':
                bindings.setdefault(oid, {})[str(payload['unit_index'])] = {
                    'operator_id': payload['operator_id'], 'capability_id': payload['capability_id']}
            elif identity not in scheduler.operator_calls:
                calls[identity] = OperatorCallState(identity, oid, payload['operator_id'],
                    payload['unit_index'], 'running', None, started_at_us=row['occurred_at_us'],
                    retry_attempt=payload.get('retry_attempt', 0), deadline_at_us=payload.get('deadline_at_us'),
                    queue_duration_ns=payload.get('queue_duration_ns', 0))
        elif identity in calls:
            if name == 'operator_call.completed':
                calls[identity] = results.get(identity) or replace(
                    calls[identity], status='lost', completed_at_us=row['occurred_at_us'])
            else:
                payload = (await storage.source(conn, 'runtime_event', row['event_id']))['payload']
                calls[identity] = replace(calls[identity], status='failed', error=_error_from_record(payload['error']),
                                          completed_at_us=row['occurred_at_us'], retry_at_us=payload.get('retry_at_us'))

    if not calls and not mapped and not bindings:
        return state
    occurrences = dict(scheduler.occurrences)
    for oid in mapped.keys() | bindings.keys():
        current = occurrences[oid]
        execution = current.execution
        if oid in mapped and 'aggregated' not in execution.completed_stages:
            execution = replace(execution, mapped_input=freeze(mapped[oid]),
                completed_stages=tuple(dict.fromkeys((*execution.completed_stages, 'input_mapped'))))
        if oid in bindings:
            execution = replace(execution, capability_bindings=freeze({**execution.capability_bindings, **bindings[oid]}))
        occurrences[oid] = replace(current, execution=execution)
    return replace(state, invocation=replace(invocation, scheduler=replace(scheduler,
        occurrences=runtime_mapping(occurrences), operator_calls=runtime_mapping({**scheduler.operator_calls, **calls}))))


def _evidence_key(path):
    if path[2] == 'operator':
        return ('mapped_inputs', path[3]) if path[4] == 'mapped_input' else ('calls', path[5])
    return path[2], path[3]


async def read_recovery_evidence(storage, conn, session_id, invocation_id):
    prefix = canonical_text(('retained', invocation_id))[:-1] + ','
    rows = await _read_records(storage, conn, session_id, RECORDS.c.path.startswith(prefix, autoescape=True))
    return [(session_id, *_evidence_key(path), value) for path, value in rows]


async def save_checkpoint_evidence(conn, checkpoint_ids):
    """Freeze retained values only when the Checkpoint matches the recovery head."""
    if not checkpoint_ids:
        return
    members = meta.tables['checkpoint_sessions']
    checkpoints = meta.tables['checkpoints']
    invocations = meta.tables['invocations']
    roots = members.alias('checkpoint_roots')
    root_invocations = invocations.alias('checkpoint_root_invocations')
    sessions = meta.tables['sessions']
    events = meta.tables['runtime_events']
    exact = select(members.c.checkpoint_id, members.c.session_id, members.c.invocation_id).join(sessions,
        (sessions.c.session_id == members.c.session_id) & (sessions.c.durable_sequence == members.c.sequence))
    exact = exact.join(events, (events.c.session_id == members.c.session_id)
        & (events.c.sequence == members.c.sequence) & events.c.state_digest.is_not(None))
    exact = exact.join(checkpoints, checkpoints.c.checkpoint_id == members.c.checkpoint_id).join(roots,
        (roots.c.checkpoint_id == members.c.checkpoint_id) & (roots.c.session_id == checkpoints.c.root_session_id)
    ).join(root_invocations, root_invocations.c.invocation_id == roots.c.invocation_id).where(
        members.c.checkpoint_id.in_(checkpoint_ids), members.c.invocation_id.is_not(None),
        root_invocations.c.status != 'completed')
    captured = (await conn.execute(exact)).all()
    for identity, sid, iid in captured:
        prefix = canonical_text(('retained', iid))[:-1] + ','
        columns = ('checkpoint_id', 'session_id', 'path', 'value_text', 'value_hash')
        await conn.execute(insert(CHECKPOINT_RECORDS).values(checkpoint_id=identity, session_id=sid, path='[]'))
        await conn.execute(insert(CHECKPOINT_RECORDS).from_select(columns,
            select(literal(identity), RECORDS.c.session_id, RECORDS.c.path, RECORDS.c.value_text,
                   RECORDS.c.value_hash).where(RECORDS.c.session_id == sid,
                   RECORDS.c.path.startswith(prefix, autoescape=True))))


async def checkpoint_evidence(storage, conn, identity):
    rows = (await conn.execute(select(CHECKPOINT_RECORDS).where(
        CHECKPOINT_RECORDS.c.checkpoint_id == identity))).mappings().all()
    captured, evidence = set(), []
    reader = SourceReader(storage, conn, None, {})
    for row in rows:
        if row['path'] == '[]':
            captured.add(row['session_id'])
        else:
            kind, key = _evidence_key(json.loads(row['path']))
            digest = row['value_hash']
            value = (json.loads(row['value_text']) if digest is None else
                     await reader._read(None, {'': digest}, (), True, frozenset()))
            evidence.append((row['session_id'], kind, key, value))
    return captured, evidence


async def completed_evidence_scopes(conn, completed):
    if not completed:
        return ()
    invocations = meta.tables['invocations']
    finished = invocations.alias('finished_roots')
    roots = select(invocations.c.invocation_id).join(finished,
        (invocations.c.session_id == finished.c.session_id) &
        (invocations.c.last_sequence <= finished.c.last_sequence)).where(finished.c.invocation_id.in_(completed),
        finished.c.parent_invocation_id.is_(None), invocations.c.parent_invocation_id.is_(None),
        invocations.c.recording_mode == 'standard', or_(invocations.c.invocation_id == finished.c.invocation_id,
            invocations.c.status.in_(('failed', 'cancelled'))))
    return (await conn.execute(select(invocations.c.session_id, invocations.c.invocation_id)
        .where(invocations.c.root_invocation_id.in_(roots)))).all()


def _retained_scopes(members):
    scopes = {}
    for sid, iid in members:
        scopes.setdefault(sid, []).append(canonical_text(('retained', iid))[:-1] + ',')
    return {sid: tuple(prefixes) for sid, prefixes in scopes.items()}


async def release_completed_evidence(conn, members):
    """Keep the current State and saved Checkpoints after a successful Root settles."""
    for offset in range(0, len(members), 200):
        scopes = []
        for sid, iid in members[offset:offset + 200]:
            prefix = canonical_text(('retained', iid))[:-1] + ','
            scopes.append((RECORDS.c.session_id == sid) & RECORDS.c.path.startswith(prefix, autoescape=True))
        await conn.execute(delete(RECORDS).where(or_(*scopes)))


async def state_field(storage, conn, session_id, path, *, reader_type=SourceReader, budget=None):
    """Open one materialized field for pointer reads without loading the Session."""
    row = (await conn.execute(select(RECORDS.c.value_text, RECORDS.c.value_hash)
        .where(RECORDS.c.session_id == session_id, RECORDS.c.path == canonical_text(path)))).first()
    if row is None:
        return None
    if budget is not None and row.value_text is not None:
        budget.consume(len(row.value_text.encode()))
    reader = reader_type(storage, conn, json.loads(row.value_text) if row.value_hash is None else None,
                         {'': row.value_hash} if row.value_hash is not None else {})
    if budget is not None:
        reader.budget = budget
    return reader


async def state_metadata(conn, session_id, path):
    """Read the inline recovery metadata used by control queries."""
    value = await conn.scalar(select(RECORDS.c.value_text).where(
        RECORDS.c.session_id == session_id, RECORDS.c.path == canonical_text(path)))
    return json.loads(value) if value is not None else None


async def materialized_context(storage, conn, session_id, path, tokens, reader_type, budget):
    """Overlay only records that contribute to the requested Context subtree."""
    # Before a numeric token, a pointer unambiguously addresses object fields.
    first_index = next((i for i, token in enumerate(tokens) if token.isascii() and token.isdecimal()), len(tokens))
    stem = (*path, *tokens[:first_index])
    key = canonical_text(stem)
    roots = tuple(canonical_text(stem[:count]) for count in range(len(path), len(stem)))
    scope = _record_scope(conn, key, key[:-1] + ',')
    if roots:
        scope = scope | RECORDS.c.path.in_(roots)
    rows = (await conn.execute(select(RECORDS.c.path, RECORDS.c.value_text, RECORDS.c.value_hash)
        .where(RECORDS.c.session_id == session_id, scope)
        .order_by(RECORDS.c.first_sequence, RECORDS.c.first_index))).all()
    parts = [(tuple(json.loads(key))[len(path):], text, digest) for key, text, digest in rows]
    return await _context_value(storage, conn, sorted(parts, key=lambda item: len(item[0])), tokens, reader_type, budget)


async def conversation_at(storage, conn, session_id, invocation_id, sequence, tokens, reader_type, budget):
    marker = ('business', invocation_id, str(sequence), 'agent_conversation')
    if not await state_metadata(conn, session_id, marker):
        return REMOVED
    prefix = canonical_text(CONVERSATION_JOURNAL)[:-1] + ','
    rows = (await conn.execute(select(RECORDS.c.path, RECORDS.c.value_text, RECORDS.c.value_hash)
        .where(RECORDS.c.session_id == session_id, _record_scope(conn, None, prefix),
               RECORDS.c.first_sequence <= sequence)
        .order_by(RECORDS.c.first_sequence, RECORDS.c.first_index))).all()
    parts = [(tuple(json.loads(key))[4:], text, digest) for key, text, digest in rows]
    return await _context_value(storage, conn, parts, tokens, reader_type, budget)


async def _context_value(storage, conn, parts, tokens, reader_type, budget):
    from .codec import pointer
    value = REMOVED
    for path, text, digest in parts:
        relative = tuple(str(key) for key in path)
        if relative == tokens[:len(relative)]:
            requested = tokens[len(relative):]
            replacement = True
        elif relative[:len(tokens)] == tokens:
            requested = ()
            replacement = False
        else:
            continue
        if text is None and digest is None:
            item = REMOVED
        else:
            if budget is not None and text is not None:
                budget.consume(len(text.encode()))
            reader = reader_type(storage, conn, json.loads(text) if digest is None else None,
                                 {'': digest} if digest is not None else {})
            if budget is not None:
                reader.budget = budget
            try:
                item = await reader.read_pointer(pointer(requested))
            except (KeyError, IndexError, TypeError):
                item = REMOVED
        if replacement:
            value = item
        elif value is not REMOVED:
            apply_record_value(value, path[len(tokens):], item)
    return value


async def _read_records(storage, conn, session_id, scope):
    rows = (await conn.execute(select(RECORDS.c.path, RECORDS.c.value_text, RECORDS.c.value_hash)
        .where(RECORDS.c.session_id == session_id, scope)
        .order_by(RECORDS.c.first_sequence, RECORDS.c.first_index))).all()
    reader = SourceReader(storage, conn, None, {})
    return [(tuple(json.loads(path)), REMOVED if value is None and digest is None else json.loads(value) if digest is None else
             await reader._read(None, {'': digest}, (), True, frozenset())) for path, value, digest in rows]
