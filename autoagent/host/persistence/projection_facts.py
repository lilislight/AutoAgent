"""Semantic changes shared by operational and historical readers.

Standard observations carry these facts directly. Debug can read the same
facts from its full Event and retains source pointers for exact value reads.
"""

SCHEDULER_ENTITIES = {
    'occurrences': 'node', 'operator_calls': 'call', 'waits': 'wait',
    'resolutions': 'route', 'boundary_resolutions': 'route',
}


def effect(path, removed):
    """Identify the semantic entity touched by a Runtime transition."""
    if not path or path[0] != 'invocation':
        return None
    if len(path) == 1:
        return 'invocation_snapshot', None
    collection = path[1]
    if len(path) == 2:
        if collection in ('pending_recovery', 'status', 'pending_outcome', 'control_state',
                          'started_at_us', 'completed_at_us'):
            return 'invocation_field', collection
        return None
    if collection == 'child_plans':
        if len(path) == 3:
            return 'child_plan', path[2]
        if len(path) == 5:
            return 'child_phase', None
        return None
    if collection != 'scheduler' or len(path) < 4:
        return None
    collection, identity = path[2:4]
    if len(path) == 4:
        kind = SCHEDULER_ENTITIES.get(collection)
        if kind is not None:
            return (kind + '_removed' if removed else kind), identity
    elif collection == 'occurrences' and tuple(path[4:]) in (('execution',), ('execution', 'phase')):
        return 'node_phase', identity
    elif collection == 'operator_calls' and path[4] in ('status', 'completed_at_us', 'execution_duration_ns'):
        return 'call_field', identity
    return None


NODE_FIELDS = ('node_id', 'scope', 'status', 'activations', 'recovery_attempts',
               'ready_at_us', 'started_at_us', 'completed_at_us', 'error')
CALL_FIELDS = ('occurrence_id', 'operator_id', 'unit_index', 'status', 'started_at_us', 'completed_at_us',
               'queue_duration_ns', 'execution_duration_ns', 'error')
WAIT_FIELDS = ('occurrence_id', 'kind', 'status', 'created_at_us', 'resumed_at_us', 'deadline_at_us',
               'has_independent_case')
INVOCATION_FIELDS = ('status', 'pending_outcome', 'control_state', 'recovery_count', 'last_recovery_id',
                     'started_at_us', 'completed_at_us', 'pending_recovery', 'input', 'output', 'error')
LIVE_FIELDS = {'node': NODE_FIELDS, 'call': CALL_FIELDS, 'wait': (*WAIT_FIELDS, 'request')}


def _select(value, fields):
    return {field: value[field] for field in fields if field in value and value[field] is not None}


def _entity(kind, value):
    if kind == 'node':
        result = _select(value, NODE_FIELDS)
        if (phase := value.get('execution', {}).get('phase')) and phase != 'none':
            result['execution'] = {'phase': phase}
        if not result.get('activations'):
            result.pop('activations', None)
        if not result.get('recovery_attempts'):
            result.pop('recovery_attempts', None)
        return result
    if kind == 'call':
        return _select(value, CALL_FIELDS)
    if kind == 'wait':
        return _select(value, WAIT_FIELDS)
    if kind == 'child_plan':
        result = _select(value, ('creation_id', 'parent_occurrence_id', 'entry_node_id', 'workflow_revision_id'))
        result['units'] = [_select(unit, ('session_id', 'invocation_id', 'phase', 'unit_index'))
                           for unit in value['units']]
        return result
    if kind == 'child_phase':
        return _select(value, ('invocation_id', 'phase'))
    if kind == 'invocation_snapshot':
        result = _select(value, INVOCATION_FIELDS)
        # Null lifecycle fields clear fields from an older version of the same Invocation.
        result.update({key: value[key] for key in ('pending_outcome', 'last_recovery_id', 'completed_at_us')
                       if key in value})
        scheduler = value.get('scheduler', {})
        result['scheduler'] = {
            key: {identity: _entity(entity, item) for identity, item in values.items()}
            for key, entity in (('occurrences', 'node'), ('operator_calls', 'call'), ('waits', 'wait'),
                                ('resolutions', 'route'), ('boundary_resolutions', 'route'),
                                ('retired_occurrences', 'retired'))
            if (values := scheduler.get(key))
        }
        if plans := value.get('child_plans'):
            result['child_plans'] = {key: _entity('child_plan', item) for key, item in plans.items()}
        return result
    return value


def trace_facts(operations, *, availability=False):
    """Capture facts from the Runtime's owned commit actions before persistence."""
    from .projections import light_record

    facts = []
    for action in operations:
        identity = effect(action.path, action.op == 'remove')
        if identity is None:
            continue
        kind, key = identity
        if kind.endswith('_removed'):
            facts.append([kind, key, None])
            continue
        if kind in LIVE_FIELDS:
            native = action.value
            metadata = {field: getattr(native, field) for field in LIVE_FIELDS[kind] if hasattr(native, field)}
            if kind == 'node':
                metadata['execution'] = {'phase': native.execution.phase}
            value = light_record(metadata, availability=availability)
        elif kind == 'node_phase':
            value = getattr(action.value, 'phase', action.value)
        else:
            value = light_record(action, availability=availability)['value']
        if kind == 'call_field':
            value = {action.path[-1]: value}
        fact = [kind, key, _entity(kind, value)]
        if action.op == 'add' and kind in ('node', 'wait'):
            fact.append(True)
        facts.append(fact)
    return facts


def projection_facts(event):
    """Return semantic changes, with an optional exact Debug source pointer."""
    if 'trace' in event:
        for kind, key, value, *flags in event['trace']:
            yield kind, key, value, (), bool(flags)
        return
    for index, action in enumerate((event.get('delta') or {}).get('operations', ())):
        path = action['path']
        target = effect(path, action['op'] == 'remove')
        if target is None:
            continue
        kind, key = target
        value = action.get('value')
        if kind == 'node_phase' and isinstance(value, dict):
            value = value.get('phase', 'none')
        if kind == 'call_field':
            value = {path[-1]: value}
        yield kind, key, value, ('delta', 'operations', index, 'value'), action['op'] == 'add'


def observation_payload(payload, event_name):
    """Derive read metadata directly from the Event's stored payload."""
    from .projections import light_record

    result = light_record(payload, availability=event_name in ('invocation.forked', 'fork.state_imported'))
    if 'wait_requests' in payload:
        result['wait_requests'] = dict.fromkeys(payload['wait_requests'])
    if event_name == 'node_occurrence.completed' and (metrics := payload.get('metrics')) is not None:
        result['metrics'] = {key: metrics[key] for key in ('call_count', 'peak_parallelism') if key in metrics}
    return result


def observation_extras(payload, metadata, event_name):
    """Keep only metadata unavailable from the canonical payload."""
    baseline = observation_payload(payload, event_name)
    extras = {key: value for key, value in metadata.items() if baseline.get(key) != value}
    if event_name == 'node_occurrence.waiting':
        # An externalized Wait request may contain its timer/Select shape.
        for key in ('deadline_at_us', 'has_independent_case'):
            if key in metadata:
                extras[key] = metadata[key]
    return extras
