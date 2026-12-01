"""Check materialized recovery state on the two supported SQL backends."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from typing_extensions import TypedDict

from sqlalchemy import func, select

from autoagent import AggregationContext, Await, ConditionContext, ContextOperation, ContextPatch, Edge, InputMappingContext, Map, Node, OutputBindingContext, RetryPolicy, SignalEndpoint, Spawn, Wait, Workflow, Recovery
from autoagent.core.app import AutoAgentApp
from autoagent.core.errors import RuntimeInfrastructureError, RuntimeTransitionError
from autoagent.core.runtime import (RuntimeEvent, RuntimeRepository, SessionOpened, InvocationStarted,
    SchedulerDelta, OccurrencePlan, SessionCheckpoint)
from autoagent.core.runtime.recovery_state import state_records
from autoagent.host import AutoAgentHost, HostRunConflict, HostSettings, ViewUnavailable
from autoagent.host.persistence import DatabaseSink, PersistenceConfig
from autoagent.host.persistence.recovery_state import prepare_state, prepare_state_batch, read_state, write_states
from autoagent.host.persistence.schema import meta
from autoagent.host.persistence.storage import Storage
from autoagent.host.persistence.models import ConflictError
from tests.postgres import PostgreSQLDatabase, POSTGRES_TEST_URL
from tests.graph_fixtures import load_graph


class Value(TypedDict):
    value: int


class SignalBody(TypedDict):
    text: str


def child_workflows():
    child = Workflow('crash-child', nodes=[Node('ask', Wait(Value, Value))])
    return [Workflow('crash-parent', nodes=[Node('spawn', Spawn(child, 'ask')), Node('await', Await())],
                     edges=[Edge('spawn', 'await')])]


def map_recovery_workflow(effects, reuse):
    def units(context: InputMappingContext) -> list[Value]:
        return [{'value': index} for index in range(context.invocation_input['value'])]

    def work(value: Value) -> Value:
        with effects.open('a') as stream:
            stream.write(f"{value['value']}\n")
        return value

    def wait_input(context: InputMappingContext) -> Value:
        return context.incoming['ask']

    def aggregate(context: AggregationContext) -> Value:
        return {'value': len(context.outputs)}

    return Workflow('crash-map', nodes=[Node('map', work, input_mapping=units, map=Map(max_parallelism=1, aggregate=aggregate),
        recovery_mode=Recovery('replay_safe', reuse_completed_calls=reuse)),
        Node('wait', Wait(Value, Value), input_mapping=wait_input)], edges=[Edge('map', 'wait', id='ask')])


def map_error_workflow(*, handled_wait=False):
    attempts = {}

    def units(context: InputMappingContext) -> list[Value]:
        return [{'value': 0}, {'value': 1}]

    def work(value: Value) -> Value:
        index = value['value']
        attempts[index] = attempts.get(index, 0) + 1
        if index == 1 or attempts[index] == 1:
            raise ValueError('same failure in both units')
        return value

    def fallback_input(context: InputMappingContext) -> Value:
        return {'value': context.incoming['error']['error']['unit_index']}

    def fallback(value: Value) -> Value:
        return value

    return Workflow('map-error-edge', nodes=[
        Node('map', work, input_mapping=units, map=Map(max_parallelism=1), retry=RetryPolicy(),
             recovery_mode=Recovery('replay_safe', reuse_completed_calls=handled_wait)),
        Node('fallback', Wait(Value, Value) if handled_wait else fallback, input_mapping=fallback_input),
    ], edges=[Edge('map', 'fallback', id='error', on='error')])


class MaterializedRecoveryContracts:
    async def test_history_compresses_subthreshold_messages_without_changing_values(self):
        """A compressible small Agent history value remains an exact Artifact."""
        from autoagent.host.persistence.codec import artifact_body
        from autoagent.host.persistence.recovery_state import _storage_value

        value = {"text": "repeat " * 400}
        artifacts = {}
        text, digest, _ = _storage_value(
            ("business", "conversation_changes", "8", "0", "items", 2), value, 8192, artifacts)
        self.assertIsNone(text)
        restored, compressed = artifact_body(artifacts[digest], digest)
        self.assertTrue(compressed)
        self.assertEqual(restored, value)
        self.assertIsNone(_storage_value(("session", "context", "other"), value, 8192, {})[1])

    async def test_standard_signal_body_is_saved_only_as_recovery_data(self):
        """The Standard observation omits a large Signal body while the inbox survives reopening."""
        from autoagent.core.runtime.values import thaw

        workflow = Workflow("signal-storage", nodes=[Node("wait", Wait(Value, Value))],
                            signal_endpoints=[SignalEndpoint("message", SignalBody)])
        configuration = HostSettings(database_url=await self.database_url())
        body = {"text": "body" * 3072}
        async with AutoAgentHost(workflows=[workflow], settings=configuration) as host:
            ref = await host.execute(workflow.id, {"value": 1}, recording_mode="standard")
            self.assertEqual((await host.join(ref)).status, "waiting")
            await host.signal(ref, "message", body, source_id="client", sequence=1)
            await host._persistence.flush()
            writer = host._persistence._writer
            events, records = (meta.tables[name] for name in ("runtime_events", "runtime_state_records"))

            async def stored():
                async with writer.storage.engine.connect() as conn:
                    observation = await conn.scalar(select(events.c.observation_text).where(
                        events.c.session_id == ref.session_id, events.c.event_name == "signal.accepted"))
                    count = await conn.scalar(select(func.count()).select_from(records).where(
                        records.c.session_id == ref.session_id, records.c.path.contains(',"signals","messages",'),
                        records.c.value_hash.is_not(None)))
                    return observation, count

            observation, artifacts = await writer.run(stored)
            self.assertLess(len(observation), 1024)
            self.assertEqual(artifacts, 1)
        async with AutoAgentHost(workflows=[workflow], settings=configuration) as host:
            state = await host._persistence.read_runtime_state(ref.session_id)
            entry, = state.invocation.signals["messages"].values()
            self.assertEqual(thaw(entry["message"]["payload"]), body)

    async def test_map_failure_unit_survives_process_exit_at_the_error_edge(self):
        """An earlier retried failure cannot replace the real failed unit after restart."""
        import asyncio
        import sys

        script = '''
import asyncio
import os
import sys
from autoagent.host import AutoAgentHost, HostSettings
from autoagent.host.runtime import Runtime
from tests.test_recovery_state_storage import map_error_workflow

original = Runtime.append_state
async def crash(self, event, state, previous, operations):
    await original(self, event, state, previous, operations)
    if event.event_name == 'node_occurrence.failed':
        os._exit(73)
Runtime.append_state = crash

async def main():
    url, mode = sys.stdin.read().splitlines()
    async with AutoAgentHost(workflows=[map_error_workflow()], settings=HostSettings(database_url=url)) as host:
        ref = await host.execute('map-error-edge', {}, session_id='error', recording_mode=mode)
        await host.join(ref)
asyncio.run(main())
'''
        for mode in ('standard', 'debug'):
            with self.subTest(mode=mode):
                url = await self.database_url()
                process = await asyncio.create_subprocess_exec(sys.executable, '-c', script,
                    stdin=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                try:
                    async with asyncio.timeout(15):
                        _, errors = await process.communicate(f'{url}\n{mode}\n'.encode())
                finally:
                    if process.returncode is None:
                        process.kill()
                        await process.wait()
                self.assertEqual(process.returncode, 73, errors.decode())
                async with AutoAgentHost(workflows=[map_error_workflow()], settings=HostSettings(database_url=url)) as host:
                    iid = (await host.list_session_invocations('error')).items[0]['invocation_id']
                    async with asyncio.timeout(10):
                        while (await host.get_execution(iid)).status == 'running':
                            await asyncio.sleep(.05)
                    result = await host.join(iid)
                    self.assertEqual(result.status, 'completed', result.error)
                    self.assertEqual(result.output, {'value': 1})

    async def test_handled_map_failure_clears_temporary_results_before_downstream_wait(self):
        """A handled failure discards the Map receipts while its Invocation is still waiting."""
        workflow = map_error_workflow(handled_wait=True)
        async with AutoAgentHost(workflows=[workflow], settings=HostSettings(database_url=await self.database_url())) as host:
            result = await host.join(await host.execute(workflow.id, {}))
            self.assertEqual(result.status, 'waiting', result.error)
            self.assertEqual(result.waits[0].request, {'value': 1})

            async def retained():
                records = meta.tables['runtime_state_records']
                async with host._persistence._writer.storage.engine.connect() as conn:
                    return await conn.scalar(select(func.count()).select_from(records).where(
                        records.c.session_id == result.session_id,
                        records.c.path.contains(',"operator",')))

            self.assertEqual(await host._persistence._writer.run(retained), 0)

    async def test_failed_child_map_recovers_through_await_in_both_modes(self):
        """Standard uses saved results only, while Debug decodes the complete Child plan."""
        from collections import Counter

        calls = Counter()

        def units(context: InputMappingContext) -> list[Value]:
            return [{'value': 0}, {'value': 1}]

        def work(value: Value) -> Value:
            index = value['value']
            calls[index] += 1
            if index == 1 and calls[index] == 1:
                raise ValueError('retry on recovery')
            return value

        def bind(context: OutputBindingContext) -> ContextPatch:
            if context.output['status'] == 'failed':
                raise ValueError('Child needs recovery')
            return ContextPatch()

        for mode, reuse, first_unit_calls in (('standard', False, 2), ('standard', True, 1), ('debug', False, 1)):
            with self.subTest(mode=mode, reuse=reuse):
                calls.clear()
                child = Workflow('recover-child', nodes=[Node('map', work, input_mapping=units,
                    map=Map(max_parallelism=1), recovery_mode=Recovery('replay_safe', reuse_completed_calls=reuse))])
                root = Workflow('recover-parent', nodes=[Node('await', Await(child, 'map'), output_binding=bind,
                    recovery_mode=Recovery('replay_safe'))])
                url = await self.database_url()
                settings = HostSettings(database_url=url)
                async with AutoAgentHost(workflows=[root], settings=settings) as host:
                    result = await host.join(await host.execute(root.id, {'value': 10}, recording_mode=mode))
                    self.assertEqual(result.status, 'failed', result.error)
                async with AutoAgentHost(workflows=[root], settings=settings) as host:
                    result = await host.recover(result.ref)
                    self.assertEqual(result.status, 'completed', result.error)
                    self.assertEqual(result.output['output'], [{'value': 0}, {'value': 1}])
                    self.assertEqual(calls, {0: first_unit_calls, 1: 2})

    async def test_debug_never_recovery_handles_released_map_input(self):
        """The default rejects reopening while opt-in can use Debug's accepted aggregate."""
        def units(context: InputMappingContext) -> list[Value]:
            return [{'value': 1}]

        def work(value: Value) -> Value:
            return value

        def aggregate(context: AggregationContext) -> Value:
            return {'value': len(context.outputs)}

        attempts = 0

        def bind(context: OutputBindingContext) -> ContextPatch:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ValueError('binding fault')
            return ContextPatch()

        for reuse in (False, True):
            with self.subTest(reuse=reuse):
                attempts = 0
                workflow = Workflow('debug-aggregate', nodes=[Node('map', work, input_mapping=units,
                    map=Map(aggregate=aggregate), output_binding=bind, recovery_mode=Recovery(reuse_completed_calls=reuse))])
                settings = HostSettings(database_url=await self.database_url())
                async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
                    failed = await host.join(await host.execute(workflow.id, {}, recording_mode='debug'))
                    self.assertEqual(failed.error.phase, 'output_binding')
                    if reuse:
                        recovered = await host.recover(failed.ref)
                        self.assertEqual(recovered.status, 'completed', recovered.error)
                        self.assertEqual(recovered.output, {'value': 1})
                    else:
                        with self.assertRaisesRegex(RuntimeTransitionError, 'RECOVERY_NOT_ALLOWED'):
                            await host.recover(failed.ref)

    async def test_standard_shutdown_checkpoint_omits_in_flight_call_inputs(self):
        """A clean Host shutdown saves the resumable cut without archiving the live Call payload."""
        import asyncio
        from threading import Event

        started = Event()

        def mapped(context: InputMappingContext) -> Value:
            return {'value': context.invocation_input['value'] + 10}

        async def work(value: Value) -> Value:
            started.set()
            await asyncio.Event().wait()
            return value

        workflow = Workflow('shutdown-call', nodes=[Node('entry', work, input_mapping=mapped)])
        url = await self.database_url()
        async with AutoAgentHost(workflows=[workflow], settings=HostSettings(database_url=url)) as host:
            await host.execute(workflow.id, {'value': 1}, session_id='shutdown')
            self.assertTrue(await asyncio.to_thread(started.wait, 10))

        async with await DatabaseSink.open(url) as sink:
            checkpoints = await sink.list_checkpoints('shutdown')
            checkpoint = await sink.get_checkpoint(checkpoints.items[0]['checkpoint_id'])
        state = checkpoint.sessions[0].state
        self.assertEqual(state.invocation.input, {'value': 1})
        occurrence = next(iter(state.invocation.scheduler.occurrences.values()))
        self.assertIsNone(occurrence.execution.mapped_input)
        call = next(iter(state.invocation.scheduler.operator_calls.values()))
        self.assertIsNone(call.input)
        self.assertEqual(call.status, 'failed')
        self.assertEqual(call.error.type, 'CancelledError')

    async def test_standard_map_crash_keeps_only_opted_in_results_until_node_commits(self):
        """A committed Map unit leaves the recovery head untouched and is reusable only when opted in."""
        import asyncio
        from collections import Counter
        import json
        import sys

        script = '''
import asyncio
import os
from pathlib import Path
import sys
from autoagent.host import AutoAgentHost, HostSettings
from autoagent.host.runtime import Runtime
from tests.test_recovery_state_storage import map_recovery_workflow

original = Runtime.append_state
async def crash_after_call(self, event, state, previous, operations):
    await original(self, event, state, previous, operations)
    if event.event_name == 'operator_call.completed':
        os._exit(73)
Runtime.append_state = crash_after_call

async def main():
    url, effects, session = sys.stdin.read().splitlines()
    workflow = map_recovery_workflow(Path(effects), session == 'reuse')
    async with AutoAgentHost(workflows=[workflow], settings=HostSettings(database_url=url)) as host:
        await host.join(await host.execute(workflow.id, {'value': 3}, session_id=session))
asyncio.run(main())
'''

        async def rows(sink, sid):
            async def load():
                storage = sink._writer.storage
                records, events = (meta.tables[name] for name in ('runtime_state_records', 'runtime_events'))
                async with storage.engine.connect() as conn:
                    values = (await conn.execute(select(records.c.path, records.c.value_text)
                        .where(records.c.session_id == sid))).all()
                    event = (await conn.execute(select(events.c.sequence, events.c.delta_text)
                        .where(events.c.session_id == sid).order_by(events.c.sequence.desc()).limit(1))).one()
                return [(json.loads(path), json.loads(value) if value else None) for path, value in values], event
            return await sink._writer.run(load)

        with TemporaryDirectory() as temp:
            for session in ('default', 'reuse'):
                with self.subTest(session=session):
                    url = await self.database_url()
                    reuse = session == 'reuse'
                    effects = Path(temp, session)
                    process = await asyncio.create_subprocess_exec(sys.executable, '-c', script,
                        stdin=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                    try:
                        async with asyncio.timeout(15):
                            _, errors = await process.communicate(f'{url}\n{effects}\n{session}\n'.encode())
                    finally:
                        if process.returncode is None:
                            process.kill()
                            await process.wait()
                    self.assertEqual(process.returncode, 73, errors.decode())
                    self.assertEqual(effects.read_text().splitlines(), ['0'])
                    async with await DatabaseSink.open(url) as sink:
                        state = await sink.read_runtime_state(session)
                        records, last = await rows(sink, session)
                    self.assertLess(state.sequence, last.sequence)
                    self.assertIsNone(last.delta_text)
                    self.assertFalse(state.invocation.scheduler.operator_calls)
                    saved = [value for path, value in records if path[0] == 'retained' and path[2] == 'operator']
                    self.assertEqual(len(saved), 2 if reuse else 0)
                    if reuse:
                        call = next(value for value in saved if isinstance(value, dict))
                        self.assertIsNone(call['input'])
                        self.assertEqual(call['output'], {'value': 0})

                    workflow = map_recovery_workflow(effects, reuse)
                    async with AutoAgentHost(workflows=[workflow], settings=HostSettings(database_url=url)) as host:
                        invocations = await host.list_session_invocations(session)
                        iid = invocations.items[0]['invocation_id']
                        async with asyncio.timeout(10):
                            while not (await host.list_execution_waits(iid, status='waiting')).items:
                                await asyncio.sleep(.05)
                        result = await host.join(iid)
                        self.assertEqual(result.status, 'waiting', result.error)
                        self.assertEqual(result.waits[0].request, {'value': 3})
                        records, _ = await rows(host._persistence, session)
                        self.assertFalse(any(path[0] == 'retained' and path[2] == 'operator' for path, _ in records))
                    self.assertEqual(Counter(effects.read_text().splitlines()), {'0': 1 if reuse else 2, '1': 1, '2': 1})

    async def test_restart_resumes_a_committed_unopened_child_plan(self):
        """A process exit after Child planning preserves the plan and the Root's recording mode."""
        import asyncio
        import sys

        url = await self.database_url()
        script = '''
import asyncio
import os
import sys
from autoagent.host import AutoAgentHost, HostSettings
from autoagent.host.runtime import Runtime
from tests.test_recovery_state_storage import child_workflows

original = Runtime.append_state
async def crash_after_plan(self, event, state, previous, operations):
    await original(self, event, state, previous, operations)
    if event.event_name == 'child_invocation.planned':
        os._exit(73)
Runtime.append_state = crash_after_plan

async def main():
    url, mode = sys.stdin.read().splitlines()
    async with AutoAgentHost(workflows=child_workflows(), settings=HostSettings(database_url=url)) as host:
        ref = await host.execute('crash-parent', {'value': 7}, session_id=mode, recording_mode=mode)
        await host.join(ref)
asyncio.run(main())
'''
        for mode in ('standard', 'debug'):
            with self.subTest(mode=mode):
                process = await asyncio.create_subprocess_exec(sys.executable, '-c', script,
                    stdin=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                try:
                    async with asyncio.timeout(15):
                        _, errors = await process.communicate(f'{url}\n{mode}\n'.encode())
                finally:
                    if process.returncode is None:
                        process.kill()
                        await process.wait()
                self.assertEqual(process.returncode, 73, errors.decode())

                async with AutoAgentHost(workflows=child_workflows(), settings=HostSettings(database_url=url)) as host:
                    page = await host.list_session_invocations(mode)
                    iid = page.items[0]['invocation_id']
                    async with asyncio.timeout(10):
                        while True:
                            members = await host.list_child_executions(iid)
                            if members.items and members.items[0]['status'] == 'waiting':
                                break
                            await asyncio.sleep(.05)
                    self.assertEqual(len(members.items), 1)
                    child = members.items[0]
                    events = await host.list_execution_events(child['invocation_id'])
                    self.assertTrue(events.items)
                    self.assertEqual(any('delta' in event['values'] for event in events.items), mode == 'debug')
                    waits = await host.list_execution_waits(child['invocation_id'], status='waiting')
                    await host.respond(iid, waits.items[0]['wait_id'], {'value': 8})
                    self.assertEqual((await host.join(iid)).status, 'completed')

    async def test_standard_saved_checkpoint_is_a_fork_position(self):
        """A saved Wait can branch even without an Event Delta at the selected position."""
        url = await self.database_url()
        workflow = Workflow('standard-checkpoint-fork', nodes=[Node('approval', Wait(Value, Value))])
        settings = HostSettings(database_url=url, persistence=PersistenceConfig(recording_mode='standard'))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            pending = await host.join(await host.execute(workflow.id, {'value': 1}))
            checkpoint = await host.create_checkpoint(pending.session_id, pinned=True)
            point = next(member['sequence'] for member in checkpoint['members'] if member['session_id'] == pending.session_id)
            branch = await host.fork(pending.invocation_id, sequence=point)
            waiting = await host.join(branch['invocation_id'])
            self.assertEqual(waiting.status, 'waiting', waiting.error)
            self.assertEqual(waiting.waits[0].request, {'value': 1})
            request = await host.get_execution_value(waiting.invocation_id, 'wait', waiting.waits[0].id, 'request')
            self.assertEqual(request, {'available': True, 'value': {'value': 1}})
            result = await host.join(await host.respond(waiting.ref, waiting.waits[0].id, {'value': 2}))
            self.assertEqual(result.output, {'value': 2})
            self.assertEqual((await host.get_invocation_summary(waiting.invocation_id))['recording_mode'], 'standard')

    async def test_large_state_array_restores_and_supports_pointer_reads(self):
        """Compressed State values preserve exact arrays and support pointer reads."""
        url = await self.database_url()
        data = [{'index': index, 'text': 'v' * 256} for index in range(90)]

        def work(value: Value) -> Value:
            return value

        workflow = Workflow('chunked-state', nodes=[Node('entry', work)])
        settings = HostSettings(database_url=url, persistence=PersistenceConfig(recording_mode='standard'))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            ref = await host.execute(workflow.id, {'value': 1}, session_id='s', session_context={'items': data})
            await host.join(ref)
            summary = await host.get_invocation_summary(ref.invocation_id)
            state = await host._persistence.read_runtime_state('s')
            self.assertEqual(state.to_record()['session']['context']['items'], data)
            view = await host.read_execution_context(ref.invocation_id, sequence=summary['last_sequence'],
                                                     scope='session', pointer='/items/64/index')
            self.assertEqual(view['value'], 64)

    async def test_one_session_can_start_a_debug_capture_between_standard_runs(self):
        """A Debug anchor admits exact state reads while Standard commits stay Delta-free."""
        url = await self.database_url()

        def work(value: Value) -> Value:
            return value

        workflow = Workflow('recording-mode-switch', nodes=[Node('entry', work)])
        settings = HostSettings(database_url=url)
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            for override, mode in ((None, 'standard'), ('debug', 'debug'), (None, 'standard')):
                ref = await host.execute(workflow.id, {'value': 1}, session_id='s', recording_mode=override)
                result = await host.join(ref)
                self.assertEqual(result.status, 'completed', result.error)
                summary = await host.get_invocation_summary(ref.invocation_id)
                self.assertEqual(summary['recording_mode'], mode)
                events = await host.list_execution_events(ref.invocation_id)
                self.assertTrue(events.items)
                self.assertEqual(any('delta' in event['values'] for event in events.items), mode == 'debug')
                if mode == 'debug':
                    position = events.items[0]['sequence']
                    restored = await host.read_execution_context(ref.invocation_id, sequence=position, scope='session')
                    self.assertTrue(restored['available'])
            anchor = next(row for row in (await host.list_checkpoints('s')).items if row['created_reason'] == 'debug_start')
            await host.set_checkpoint_pinned(anchor['checkpoint_id'], False)
            with self.assertRaises(HostRunConflict):
                await host.delete_checkpoint(anchor['checkpoint_id'])
            duplicate = await host.create_checkpoint('s', sequence=anchor['sequence'])
            self.assertEqual(duplicate['created_reason'], 'debug_start')
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            following = await host.join(await host.execute(workflow.id, {'value': 9}, session_id='s'))
            self.assertEqual(following.output, {'value': 9})

    async def test_standard_host_restarts_and_resumes_a_durable_wait(self):
        """The Host locates and responds to the original Wait without replaying Event Deltas."""
        url = await self.database_url()
        workflow = Workflow('standard-approval', nodes=[Node('approval', Wait(Value, Value))])
        settings = HostSettings(database_url=url, persistence=PersistenceConfig(recording_mode='standard'))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            waiting = await host.join(await host.execute(workflow.id, {'value': 1}))
            self.assertEqual(waiting.status, 'waiting', waiting.error)
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            result = await host.join(await host.respond(waiting.ref, waiting.waits[0].id, {'value': 2}))
            self.assertEqual(result.status, 'completed', result.error)
            self.assertEqual(result.output, {'value': 2})
            self.assertEqual(result.ref, waiting.ref)

    async def test_idle_reclaims_replaced_recovery_values(self):
        """Replacing large State values frees unreferenced Artifacts without losing the current State."""
        import asyncio
        import hashlib

        from autoagent.host.persistence.codec import DOMAIN, canonical

        removed, current = 'old-value:' * 1000, 'new-value:' * 1000
        previous_hash = hashlib.sha256(DOMAIN + canonical({'text': removed})).hexdigest()

        def work(value: Value) -> Value:
            return value

        def store_old(context: OutputBindingContext) -> ContextPatch:
            return ContextPatch(session=(ContextOperation.set('text', removed),))

        def store_new(context: OutputBindingContext) -> ContextPatch:
            return ContextPatch(session=(ContextOperation.set('text', current),))

        workflow = Workflow('recovery-garbage', nodes=[Node('entry', work, output_binding=store_old),
            Node('exit', work, output_binding=store_new)], edges=[Edge('entry', 'exit')])
        settings = HostSettings(database_url=await self.database_url())
        with patch('autoagent.host.persistence.writer.RECOVERY_ARTIFACT_SWEEP_BYTES', 1), \
             patch('autoagent.host.persistence.writer.RECOVERY_ARTIFACT_IDLE_SECONDS', .05):
            async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
                ref = await host.execute(workflow.id, {'value': 1}, session_id='s')
                self.assertEqual((await host.join(ref)).status, 'completed')
                sink = host._persistence

                async def pending_bytes():
                    return sink._writer.storage.recovery_artifact_bytes

                async with asyncio.timeout(5):
                    while await sink._writer.run(pending_bytes):
                        await asyncio.sleep(.02)
                self.assertEqual((await sink.read_runtime_state('s')).session.context['text'], current)

                async def removed_from_storage():
                    async with sink._queries.view(control=True) as (conn, _, _, _):
                        artifacts = meta.tables['artifacts']
                        return not await conn.scalar(select(artifacts.c.hash).where(artifacts.c.hash == previous_hash))

                self.assertTrue(await sink._writer.run(removed_from_storage))

    async def test_buffered_standard_joins_and_keeps_operational_summary(self):
        """Buffered state and summary reads agree with the committed output."""
        url = await self.database_url()

        def work(value: Value) -> Value:
            return {'value': value['value'] + 1}

        workflow = Workflow('standard-buffered', nodes=[Node('entry', work)])
        settings = HostSettings(database_url=url,
            persistence=PersistenceConfig(mode='buffered', recording_mode='standard'))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            ref = await host.execute(workflow.id, {'value': 4})
            observed = await host.wait_execution(ref.invocation_id, until='terminal', timeout=10)
            self.assertEqual(observed['status'], 'completed')
            result = await host.join(ref)
            self.assertEqual(result.output, {'value': 5})
            await host._persistence.flush()
            summary = await host.get_invocation_summary(ref.invocation_id)
            self.assertEqual(summary['recording_mode'], 'standard')
            self.assertEqual(summary['counts']['calls'], {'completed': 1})

    async def test_standard_business_output_survives_later_invocation(self):
        """Historical Workflow results remain readable while omitted Node values are unavailable."""
        def work(value: Value) -> Value:
            return value

        workflow = Workflow('standard-business-output', nodes=[Node('entry', work)])
        settings = HostSettings(database_url=await self.database_url())
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            first = await host.join(await host.execute(workflow.id, {'value': 1}, session_id='s'))
            view = await host.get_execution_view(first.invocation_id)
            await host.join(await host.execute(workflow.id, {'value': 2}, session_id='s'))
            self.assertEqual(await view.output(), {'value': 1})
            node = await view.node('entry').one()
            with self.assertRaises(ViewUnavailable):
                await node.output()

    async def test_background_projection_rebuilds_standard_and_debug_from_stored_events(self):
        """Both modes rebuild calls, conditional routes and active Waits from stored facts."""
        url = await self.database_url()

        def work(value: Value) -> Value:
            return value

        def condition(context: ConditionContext) -> bool:
            return context.output['value'] == 1

        workflow = Workflow('background-recording', nodes=[Node('entry', work), Node('ask', Wait(Value, Value))],
                            edges=[Edge('entry', 'ask', condition, id='ask')])
        settings = HostSettings(database_url=url, persistence=PersistenceConfig(
            projection_mode='background', projection_idle_seconds=600, projection_quiet_seconds=600,
            projection_cache_enabled=False))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            standard = await host.execute(workflow.id, {'value': 1})
            debug = await host.execute(workflow.id, {'value': 1}, recording_mode='debug')
            pending = [await host.join(ref) for ref in (standard, debug)]
            self.assertEqual([result.status for result in pending], ['waiting', 'waiting'])

            async def projection_count():
                async def query():
                    async with host._persistence._writer.storage.engine.connect() as conn:
                        return await conn.scalar(select(func.count()).select_from(meta.tables['operator_calls']))
                return await host._persistence._writer.run(query)

            self.assertEqual(await projection_count(), 0)
            import json

            async def stored_trace():
                events = meta.tables['runtime_events']
                async with host._persistence._writer.storage.engine.connect() as conn:
                    return (await conn.execute(select(events.c.delta_text, events.c.observation_text).where(
                        events.c.invocation_id == standard.invocation_id,
                        events.c.event_name == 'node_occurrence.completed'))).one()

            delta, observation = await host._persistence._writer.run(stored_trace)
            self.assertIsNone(delta)
            observed = json.loads(observation)
            self.assertNotIn('operations', observed)
            self.assertNotIn('payload', observed)
            self.assertIn('node', {fact[0] for fact in observed['trace']})
            expected = None
            for rebuild in ('cold', 'details', 'operational'):
                if rebuild == 'details':
                    await host.build_query_projections(rebuild=True)
                elif rebuild == 'operational':
                    await host._persistence.rebuild_projections()
                    self.assertEqual(await projection_count(), 0)
                    await host.build_query_projections()
                snapshots = []
                for ref in (standard, debug):
                    summary = await host.get_invocation_summary(ref.invocation_id)
                    self.assertEqual(summary['counts']['calls']['completed'], 1)
                    nodes = await host.list_node_executions(ref.invocation_id)
                    calls = await host.list_operator_calls(ref.invocation_id)
                    edges = await host.list_edge_evaluations(ref.invocation_id)
                    waits = await host.list_execution_waits(ref.invocation_id, status='waiting')
                    self.assertTrue(edges.items)
                    self.assertEqual(len(waits.items), 1)
                    snapshots.append((summary['recording_mode'], nodes.items, calls.items, edges.items, waits.items))
                if expected is None:
                    expected = snapshots
                    self.assertEqual(await projection_count(), 0)
                else:
                    self.assertEqual(snapshots, expected)
                    self.assertEqual(await projection_count(), 4)
            for result in pending:
                finished = await host.join(await host.respond(result.ref, result.waits[0].id, {'value': 2}))
                self.assertEqual(finished.output, {'value': 2})

    async def test_terminal_map_reuses_completed_units_from_state_records(self):
        """Repeated recovery reuses saved Map results and a pinned Checkpoint retains its own results."""
        from collections import Counter

        calls = Counter()

        def units(context: InputMappingContext) -> list[Value]:
            return [{'value': index} for index in range(context.invocation_input['value'])]

        def work(value: Value) -> Value:
            index = value['value']
            calls[index] += 1
            if index in {2, 3} and calls[index] == 1:
                raise ValueError('transient')
            return value

        workflow = Workflow('recover-materialized-map', nodes=[Node('entry', work,
            input_mapping=units, map=Map(max_parallelism=1),
            recovery_mode=Recovery('replay_safe', reuse_completed_calls=True))])
        settings = HostSettings(database_url=await self.database_url(),
                                persistence=PersistenceConfig(recording_mode='standard'))
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            failed = await host.join(await host.execute(workflow.id, {'value': 4}, session_id='s'))
            self.assertEqual(failed.status, 'failed', failed.error)
            checkpoint = await host.create_checkpoint('s', pinned=True)
            point = next(member['sequence'] for member in checkpoint['members'] if member['session_id'] == 's')
        async with AutoAgentHost(workflows=[workflow], settings=settings) as host:
            recovered = await host.recover(failed.ref)
            self.assertEqual(recovered.status, 'failed', recovered.error)
            recovered = await host.recover(failed.ref)
            self.assertEqual(recovered.status, 'completed', recovered.error)
            self.assertEqual(recovered.ref, failed.ref)
            self.assertEqual(calls, {0: 1, 1: 1, 2: 2, 3: 2})
            self.assertEqual(recovered.output, [{'value': index} for index in range(4)])
            branch = await host.fork(failed.invocation_id, sequence=point)
            forked = await host.join(branch['invocation_id'])
            self.assertEqual(forked.output, recovered.output)
            self.assertEqual(calls, {0: 1, 1: 1, 2: 3, 3: 3})

    async def test_call_commit_reopens_without_serializing_delta(self):
        """Losing a Call completion acknowledgement does not invoke the Operator twice."""
        url = await self.database_url()
        calls = []

        def work(value: Value) -> Value:
            calls.append(value)
            return {'value': value['value'] + 1}

        workflow = Workflow('reopen-committed-call', nodes=[Node('entry', work)])
        async with await DatabaseSink.open(url) as sink:
            class Disconnect:
                event = None

                async def append_state(self, event, state, previous, operations):
                    await sink.append_state(event, state, previous, operations)
                    if event.event_name == 'operator_call.completed' and self.event is None:
                        self.event = event
                        raise OSError('lost Call completion ACK')

            disconnect = Disconnect()
            first = AutoAgentApp(runtime_repository=RuntimeRepository(state_sink=disconnect))
            try:
                first.register_workflow(workflow)
                await sink.register_workflow(first.workflow_definition_snapshot(workflow.id))
                with patch.object(RuntimeEvent, 'to_record', side_effect=AssertionError('serialized full Event')):
                    with self.assertRaises(RuntimeInfrastructureError):
                        await first.ainvoke(workflow, {'value': 1}, session_id='s')
                self.assertIsNotNone(disconnect.event)
                async def traces():
                    events = meta.tables['runtime_events']
                    async with sink._writer.storage.engine.connect() as conn:
                        return await conn.scalar(select(func.count(events.c.delta_text)))
                self.assertEqual(await sink._writer.run(traces), 0)
                state = await sink.read_runtime_state('s')
                self.assertEqual(state.last_event_id, disconnect.event.id)
                checkpoint = SessionCheckpoint.from_state(state)
            finally:
                await first.aclose()
        second = AutoAgentApp()
        try:
            second.register_workflow(workflow)
            ref = load_graph(second, checkpoint).invocations[0]
            result = await second.arecover(ref)
            self.assertEqual(result.status, 'completed', result.error)
            self.assertEqual(result.output, {'value': 2})
            self.assertEqual(calls, [{'value': 1}])
        finally:
            await second.aclose()

    async def test_reopen_reads_the_last_whole_commit_without_event_history(self):
        """Store a candidate atomically, reject gaps, and hydrate after the connection closes."""
        url = await self.database_url()
        store = Storage(url)
        try:
            await store.open()
            repository = RuntimeRepository()
            opened = await repository.commit(session_id='s', invocation_id=None, payload=SessionOpened({'value': 1}))
            initial = prepare_state(state_records(opened, repository.state('s')))
            started = await repository.commit(session_id='s', invocation_id='i',
                payload=InvocationStarted('w', 'revision', 'entry', {'value': 2}),
                scheduler_delta=SchedulerDelta(ready=(OccurrencePlan('entry@root', 'entry', ()),)))
            expected = repository.state('s')
            following = prepare_state(state_records(started, expected))
            async def write(conn, *states):
                positions = [('s', state) for state in states]
                await write_states(store, conn, positions, prepare_state_batch(positions, 32))

            async with store.transaction() as conn:
                with self.assertRaises(ConflictError):
                    await write(conn, following)
                await write(conn, initial)
            with self.assertRaisesRegex(RuntimeError, 'rollback'):
                async with store.transaction() as conn:
                    await write(conn, following)
                    raise RuntimeError('rollback')
            async with store.transaction() as conn:
                self.assertEqual((await read_state(store, conn, 's')).sequence, 1)
                await write(conn, following, following)
        finally:
            await store.close()

        reader = Storage(url, read_only=True)
        try:
            await reader.open()
            async with reader.engine.connect() as conn:
                self.assertEqual(await conn.scalar(select(func.count()).select_from(meta.tables['runtime_events'])), 0)
                self.assertEqual(await read_state(reader, conn, 's'), expected)
        finally:
            await reader.close()


class SQLiteRecoveryStateTests(MaterializedRecoveryContracts, unittest.IsolatedAsyncioTestCase):
    async def database_url(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return 'sqlite+aiosqlite:///' + str(Path(directory.name) / 'runtime.db')


@unittest.skipUnless(POSTGRES_TEST_URL, 'PostgreSQL configuration required')
class PostgreSQLRecoveryStateTests(MaterializedRecoveryContracts, unittest.IsolatedAsyncioTestCase):
    async def database_url(self):
        database = PostgreSQLDatabase()
        self.addAsyncCleanup(database.close)
        return await database.create()
