"""Materialized Runtime State records for stores without an Event journal."""

from collections.abc import Mapping
from dataclasses import dataclass, replace

from .events import RuntimeEvent
from .operations import PathToken, _encode_runtime
from .recovery import recovery_evidence
from .state import ChildResult, NodeExecutionState, RuntimeState, _context_path_from_key, _invocation_record, _session_record, runtime_mapping


_MAPS = frozenset({
    ('invocation', 'child_plans'),
    ('invocation', 'resume_receipts'),
    ('invocation', 'resume_receipt_frontiers'),
    ('invocation', 'signals', 'messages'),
    ('invocation', 'signals', 'receipts'),
    ('invocation', 'signals', 'sources'),
    ('invocation', 'signals', 'frontiers'),
    *(('invocation', 'scheduler', name) for name in (
        'node_executions', 'occurrence_ids', 'retired_occurrences', 'occurrences',
        'resolutions', 'boundary_resolutions', 'operator_calls', 'waits',
    )),
})
_CONTAINERS = _MAPS | {
    ('session',), ('invocation',), ('invocation', 'scheduler'), ('invocation', 'signals'),
}
_ABSENT = object()
REMOVED = object()
_OVERLAYS = frozenset({'occurrences', 'operator_calls'})
READY = ('invocation', 'scheduler', 'ready')
_CONVERSATION = ('session', 'context', 'agent_conversation')
CONVERSATION_JOURNAL = ('business', 'conversation_changes')


@dataclass(frozen=True, slots=True)
class StateValue:
    """An owned value taken from immutable Runtime State."""

    native: object


def _render_value(value):
    return _encode_runtime(value.native) if isinstance(value, StateValue) else value


@dataclass(frozen=True, slots=True)
class StateRecords:
    """Current values to replace at one acknowledged Session position."""

    sequence: int
    event_id: str
    schema_version: int
    reset: tuple[tuple[PathToken, ...], ...]
    values: dict[tuple[PathToken, ...], object]
    seed: bool = False
    advance: bool = True
    sparse: bool = False

    def rendered_values(self):
        return {path: _render_value(value) for path, value in self.values.items()}


def _record_path(path):
    if (_context_path(path) or path[:2] == ('invocation', 'child_plans') and len(path) == 5
            or path[:3] == ('invocation', 'scheduler', 'occurrences') and path[4:6] == ('execution', 'inline_commands')):
        return path
    for end in range(1, len(path)):
        prefix = path[:end]
        if prefix in _CONTAINERS or _overlay_parent(prefix):
            continue
        return prefix
    return path


def _overlay_parent(path):
    return (len(path) == 3 and path[:2] == ('invocation', 'child_plans')
            or len(path) >= 4 and path[:2] == ('invocation', 'scheduler')
            and path[2] in _OVERLAYS
            and (len(path) == 4 or (path[2] == 'occurrences' and path[4:] == ('execution',))))


def _context_path(path):
    return len(path) >= 2 and path[0] in ('session', 'invocation') and path[1] in ('context', 'context_path_revisions')


def _value_at(state, path):
    value = state
    for depth, key in enumerate(path):
        if depth == 2 and _context_path(path) and path[1] == 'context_path_revisions':
            key = _context_path_from_key(key)
        if isinstance(value, Mapping):
            value = value.get(key, _ABSENT)
        elif isinstance(key, int):
            value = value[key] if key < len(value) else _ABSENT
        else:
            value = getattr(value, key, _ABSENT)
        if value is _ABSENT:
            break
    return value


def _split(values, path, record):
    if path == READY:
        values[path] = []
        for identity in record:
            values[(*path, identity)] = None
    elif path in _CONTAINERS and isinstance(record, dict):
        values[path] = {}
        for key, child in record.items():
            _split(values, (*path, key), child)
    else:
        values[path] = record


def state_records(event: RuntimeEvent, state: RuntimeState, previous: RuntimeState | None = None, *, operations=None,
                  seed=False, workflow=None) -> StateRecords:
    """Read changed values from the committed candidate, without replay or diff encoding."""
    if event.sequence != state.sequence or event.id != state.last_event_id:
        raise ValueError('Event and recovery State positions must match.')

    if operations is None:
        operations = event.delta.operations if event.delta else ()
    if workflow is not None:
        operations = tuple(op for op in operations if not _operator_value_path(op.path, state, previous))
    paths = ({('session',): None, ('invocation',): None} if seed else
             dict.fromkeys(_record_path(op.path) for op in operations if op.path[:3] != READY or op.path == READY))
    if previous is None and not seed and any(op.path[:3] == READY and op.op == 'remove' for op in operations):
        paths[READY] = None
    values, reset = {}, []
    selected = set()
    for path in sorted(paths, key=len):
        if any(path[:end] in selected for end in range(1, len(path))):
            continue
        selected.add(path)
        native = _value_at(state, path)
        if (path in _CONTAINERS or path == READY or (native is _ABSENT and not _context_path(path)) or
                (_context_path(path) and (len(path) == 2 or previous is None
                                          or isinstance(_value_at(previous, path), (Mapping, tuple)))) or
                _overlay_parent(path) and (previous is None or _value_at(previous, path) is not _ABSENT)):
            reset.append(path)
        if native is _ABSENT:
            if _context_path(path) and len(path) > 2:
                values[path] = REMOVED
            continue
        if (workflow is not None and path[:3] == ('invocation', 'scheduler', 'occurrences')
                and path[4:] == ('execution',)):
            occurrence = state.invocation.scheduler.occurrences[path[3]]
            if _ordinary_node(workflow.node(occurrence.node_id)):
                native = _ordinary_workspace(native)
        if path == ('session',):
            record = _session_record(native)
        elif path == ('invocation',):
            record = _invocation_record(native)
        elif path in _CONTAINERS or path == READY:
            record = _encode_runtime(native)
        else:
            values[path] = StateValue(native)
            continue
        _split(values, path, record)
    if not any(READY[:length] in selected for length in range(1, len(READY) + 1)):
        for op in operations:
            if op.path[:3] == READY and len(op.path) == 4:
                if op.op == 'remove':
                    reset.append((*READY, previous.invocation.scheduler.ready[op.path[3]]))
                else:
                    values[(*READY, op.value)] = None
    if state.invocation is not None:
        owner = state.invocation.id
        for path in selected:
            if path[:3] == ('invocation', 'scheduler', 'waits') and len(path) == 4:
                wait = _value_at(state, path)
                if wait is not _ABSENT and wait.status in ('resumed', 'cancelled'):
                    values['control', owner, 'wait', wait.id] = dict(
                        status=wait.status, kind=wait.kind, occurrence_id=wait.occurrence_id)
        if (isinstance(state.invocation, ChildResult) and previous is not None
                and previous.invocation is not None and not isinstance(previous.invocation, ChildResult)):
            snapshot = previous
            if workflow is not None:
                # Terminal Call metadata in the live child no longer owns
                # ordinary outputs. Only independently saved results can be reused.
                child = previous.invocation
                calls = runtime_mapping({key: call for key, call in child.scheduler.operator_calls.items()
                                         if not _ordinary_call(call)})
                snapshot = replace(previous, invocation=replace(child,
                    scheduler=replace(child.scheduler, operator_calls=calls)))
            values['retained', owner, 'full_state', owner] = snapshot.to_record()
        for kind, identity, item in recovery_evidence(event, state, previous, operations):
            if workflow is not None and kind == 'calls' and _ordinary_call(item):
                continue
            if workflow is not None and kind == 'workspaces':
                occurrence = previous.invocation.scheduler.occurrences.get(identity)
                if occurrence is not None and _ordinary_node(workflow.node(occurrence.node_id)):
                    if not (item.inline_commands or item.command_inputs or item.reused_calls):
                        continue
                    # Mapped input for an opt-in Node is saved once separately.
                    # Preserve it when results are carried across multiple recoveries.
                    workspace = _ordinary_workspace(item)
                    if item.reused_calls and 'input_mapped' in item.completed_stages and 'aggregated' not in item.completed_stages:
                        workspace = replace(workspace, mapped_input=item.mapped_input, completed_stages=('input_mapped',))
                    item = workspace
            values['retained', owner, kind, identity] = StateValue(item)
        if event.event_name == 'invocation.completed':
            if state.session.context.get('agent_conversation') is not None:
                values['business', owner, str(state.sequence), 'agent_conversation'] = True
    _conversation_journal(state, previous, operations, seed, values)
    return StateRecords(state.sequence, event.id, state.schema_version, tuple(reset), values, seed, sparse=workflow is not None)


def _conversation_journal(state, previous, operations, seed, values):
    """Retain the changes needed to read a completed Agent turn at its original cut."""
    prefix = (*CONVERSATION_JOURNAL, str(state.sequence))
    if seed or any(op.path == _CONVERSATION[:len(op.path)] for op in operations):
        current = state.session.context.get(_CONVERSATION[-1], _ABSENT)
        old = previous.session.context.get(_CONVERSATION[-1], _ABSENT) if previous and previous.session else _ABSENT
        if seed or current is not old:
            value = REMOVED if current is _ABSENT else StateValue(current)
            values[(*prefix, '0')] = value
        return
    for index, op in enumerate(operations):
        if op.path[:len(_CONVERSATION)] == _CONVERSATION:
            values[(*prefix, str(index), *op.path[len(_CONVERSATION):])] = (
                REMOVED if op.op == 'remove' else StateValue(op.value))


def _ordinary_call(call):
    return call is not None and not call.operator_id.startswith('system_command:')


def _ordinary_workspace(value):
    if value.phase == 'none':
        return value
    return NodeExecutionState(phase='faulted' if value.fault is not None else 'started', fault=value.fault,
        inline_commands=value.inline_commands, reused_calls=value.reused_calls, command_inputs=value.command_inputs)


def _ordinary_node(node):
    from ..operators import Operator
    from ..workflow import Capability

    return isinstance(node.executable, (Operator, Capability))


def _operator_value_path(path, state, previous):
    if len(path) < 4 or path[:3] != ('invocation', 'scheduler', 'operator_calls'):
        return False
    for position in (state, previous):
        if position is not None and position.invocation is not None and not isinstance(position.invocation, ChildResult):
            call = position.invocation.scheduler.operator_calls.get(path[3])
            if call is not None:
                return _ordinary_call(call)
    return False


_OPERATOR_PHASES = frozenset({
    'input.mapped', 'capability.resolved', 'node.aggregated', 'output.bound', 'routing.resolved',
    'operator_call.started', 'operator_call.completed', 'operator_call.failed',
})


def standard_state_records(event, state, previous, operations, workflow, *, seed=False):
    """Advance the recovery cut at control boundaries and save opted-in results separately."""
    name, payload = event.event_name, event.payload
    invocation = state.invocation
    if invocation is not None and name in _OPERATOR_PHASES:
        call = invocation.scheduler.operator_calls.get(getattr(payload, 'call_id', None))
        occurrence_id = call.occurrence_id if call else getattr(payload, 'occurrence_id', None)
        occurrence = invocation.scheduler.occurrences.get(occurrence_id)
        node = workflow.node(occurrence.node_id) if occurrence is not None else None
        if node is not None and _ordinary_node(node):
            values = {}
            if node.recovery_mode.reuse_completed_calls:
                prefix = ('retained', invocation.id, 'operator', occurrence_id)
                if name == 'input.mapped':
                    values[(*prefix, 'mapped_input')] = StateValue(payload.mapped_input)
                elif name == 'operator_call.completed' and _ordinary_call(call):
                    values[(*prefix, 'calls', call.id)] = StateValue(replace(call, input=None))
            return StateRecords(state.sequence, event.id, state.schema_version, (), values, advance=False, sparse=True)

    result = state_records(event, state, previous, operations=operations, seed=seed, workflow=workflow)
    if name in ('node_occurrence.completed', 'node_occurrence.failed'):
        prefix = ('retained', invocation.id, 'operator', payload.occurrence_id)
        occurrence = previous.invocation.scheduler.occurrences[payload.occurrence_id]
        if workflow.node(occurrence.node_id).recovery_mode.reuse_completed_calls:
            from ..executor.workflow_executor import WorkflowExecutor

            if name == 'node_occurrence.completed' or WorkflowExecutor._failure_handled(
                    workflow, invocation.scheduler, payload.occurrence_id):
                result = replace(result, reset=(*result.reset, prefix))
    elif name == 'invocation.reopened':
        prefix = ('retained', invocation.id, 'operator')
        for oid in invocation.scheduler.ready:
            occurrence = invocation.scheduler.occurrences[oid]
            execution = occurrence.execution
            if ('input_mapped' in execution.completed_stages and
                    workflow.node(occurrence.node_id).recovery_mode.reuse_completed_calls):
                result.values[(*prefix, oid, 'mapped_input')] = StateValue(execution.mapped_input)
        result = replace(result, reset=(*result.reset, prefix))
    return result


def restore_state(records, *, sequence, event_id, schema_version) -> RuntimeState:
    """Hydrate one typed Runtime State directly from its materialized records."""
    state = dict(session=None, invocation=None, sequence=sequence, last_event_id=event_id,
                 schema_version=schema_version)
    owned = set()
    for path, value in sorted(records, key=lambda item: len(item[0])):
        if path[0] not in ('session', 'invocation'):
            continue
        if len(path) == 4 and path[:3] == READY:
            apply_record_value(state, (*READY, len(state['invocation']['scheduler']['ready'])), path[3], owned=owned)
        else:
            apply_record_value(state, path, {} if path in _CONTAINERS and isinstance(value, dict) else value, owned=owned)
    return RuntimeState.from_record(state)


def apply_record_value(root, path, value, *, owned=None):
    """Apply a stored descendant value to its JSON parent."""
    parent = root
    for depth, key in enumerate(path[:-1], 1):
        child = parent[key]
        if owned is not None and (prefix := path[:depth]) not in owned:
            parent[key] = child = child.copy()
            owned.add(prefix)
        parent = child
    key = path[-1]
    if value is REMOVED:
        parent.pop(key, None)
    elif isinstance(parent, list) and key == len(parent):
        parent.append(value)
    else:
        parent[key] = value
