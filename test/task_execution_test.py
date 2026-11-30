"""Portable contracts, readiness, single-task execution and durable launch recovery."""
import concurrent.futures
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import task_runtime_test as fixtures
import task_lease_test as shared
from task_runtime import store as storage
from task_runtime import execution, git_support, interfaces, leases, lifecycle, main_io, maintenance, runtime, signals, task_io
from task_runtime.store import CONTROL, GitFailure, Snapshot, TaskError, atomic_json, digest


def declaration(readiness='inbox', inbox=None, reads=None):
    return dict(schema_version=1, inbox=inbox if inbox is not None else ['work', 'signal-changed'],
                signals=dict(reads=reads or [], writes=['report']), readiness=readiness)


class ExecutionTest(fixtures.RuntimeCase):
    def setUp(self):
        super().setUp()
        fixture = fixtures.ROOT / 'test/fixtures/task_execution_worker.py'
        self.worker = self.base / 'installed-worker'
        self.worker.write_text(fixture.read_text().replace('__RUNTIME_FOUNDATION__', str(fixtures.ROOT / 'foundation')))
        self.worker.chmod(0o700)

    def setup_tasks(self, *tasks):
        for task_id in tasks or ('t',):
            self.add(task_id, interface=declaration())
        signals.enable(self.sa, 'signals')

    def send(self, task='t', mid='one', kind='work'):
        return task_io.send(self.sa, 'send-' + task + '-' + mid, task, mid, kind, {})

    def execute(self, operation='invocation', tasks=None, store=None, **kwargs):
        return execution.execute(store or self.sa, operation, tasks or ['t'], 'worker', str(self.worker), **kwargs)

    def result_file(self, run_id):
        local = json.loads(runtime.local_state(self.sa, 't', run_id).read_text())
        return Path(local['path']).parent / 'result.json'

    def stop_before_finish(self, *, input_results=None, multi=False):
        self.add('t', max_runners=2 if multi else 1, interface=declaration('manual' if multi else 'inbox'))
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        self.send(mid='two')
        self.script("""import json, sys
from pathlib import Path
c = json.loads(Path(sys.argv[1]).read_text())
run = c['run']
data = Path(c['workspace']) / run['data_path']
data.mkdir(parents=True, exist_ok=True)
(data / 'report.txt').write_text('original report')
result = {k: run[k] for k in ('task_id', 'run_id', 'generation')}
result.update(protocol=c['protocol'], outcome='succeeded', summary='done')
""" + ('result["input_results"] = ' + repr(input_results) + '\n' if input_results is not None else '')
                    + "Path(c['result_path']).write_text(json.dumps(result))\n")
        with patch.object(runtime, 'publish', side_effect=TaskError('before finish')), self.assertRaisesRegex(TaskError, 'before finish'):
            self.execute('original', force=multi)
        return runtime.list_runs(self.sb.snapshot(), 't')[0]

    def test_missing_workspace_and_invalid_exit_code_never_acknowledge_inputs(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        state = runtime.local_state(self.sa, 't', run['run_id'])
        work = Path(json.loads(state.read_text())['path'])
        moved = work.with_name('moved')
        work.rename(moved)
        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'invalid_executor_result')
        moved.rename(work)
        marker = state.with_suffix('.execution.json')
        atomic_json(marker, dict(json.loads(marker.read_text()), exit_code=False))
        for caller in ('original', 'new'):
            with self.assertRaises(execution.InvalidExecutorResult):
                self.execute(caller)
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'pending')

    def test_unregistered_stopped_workspace_does_not_block_checking_other_tasks(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        self.add('other', interface=declaration())
        self.send(task='other', mid='fresh')
        git_entry = self.result_file(run['run_id']).parent / 'work' / '.git'
        registration = git_entry.read_bytes()
        try:
            git_entry.write_text('gitdir: missing-directory\n')
            decisions = execution.plan(self.sa, ['t', 'other'])['decisions']
        finally:
            git_entry.write_bytes(registration)
        self.assertEqual([(row['task_id'], row['ready'], row['reason']) for row in decisions],
                         [('t', False, 'invalid_executor_result'), ('other', True, 'inputs_ready')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'pending')

    def test_finished_authority_wins_when_local_evidence_disappears(self):
        run = self.stop_before_finish()
        rid = run['run_id']
        state = runtime.local_state(self.sa, 't', rid)
        read_result = execution.stopped_result
        def finish_during_read(*args, **options):
            if not state.exists():
                return read_result(*args, **options)
            runtime.recover(self.sb, 'settle', 't', rid, stopped=True, settled=True, evidence='fixture')
            state.rename(state.with_suffix('.held'))
            return read_result(*args, **options)
        select = execution.select
        def finish_after_selection(*args, **options):
            choice = select(*args, **options)
            during_read.side_effect = finish_during_read
            return choice
        with patch.object(execution, 'stopped_result', wraps=read_result) as during_read, patch.object(
                execution, 'select', side_effect=finish_after_selection):
            result = self.execute('new')
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=rid, outcome='lost')])

    def test_original_invocation_replays_a_new_callers_finish_during_its_ownership_check(self):
        run = self.stop_before_finish()
        check = runtime.check
        concurrent = []
        def finish_before_check(*args, **kwargs):
            # Only the original invocation is paused. The new caller runs normally.
            with patch.object(runtime, 'check', side_effect=check):
                concurrent.append(self.execute('new-id'))
            return check(*args, **kwargs)
        with patch.object(runtime, 'check', side_effect=finish_before_check), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            original = self.execute('original')
        expected = [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')]
        self.assertEqual(original['steps'], expected)
        self.assertEqual([result['steps'] for result in concurrent], [expected])

    def test_recovery_replays_the_request_frozen_by_a_concurrent_caller(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        original_publish = runtime.publish
        raced = False

        def prepare_before_publish(store, operation_id, task_id, run_id, **options):
            nonlocal raced
            raced = True
            frozen = dict(options, input_results={'one': {'status': 'failed'}})
            with patch.object(store, 'transact', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
                original_publish(store, operation_id, task_id, run_id, **frozen)
            return original_publish(store, operation_id, task_id, run_id, **options)

        with patch.object(runtime, 'publish', side_effect=prepare_before_publish), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = self.execute('retry')
        self.assertTrue(raced)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        status = task_io.status(self.sb, 't', 'one')
        self.assertEqual(status['receipt']['result'], {'status': 'failed'})

    def test_successful_finish_survives_a_local_journal_error_after_push(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        run_id = run['run_id']
        operation_id = 'finish-' + run_id
        result = execution.worker_result(self.result_file(run_id), run)
        write = storage.atomic_json
        attempted = False

        def fail_confirmation(path, value):
            nonlocal attempted
            if path.name == operation_id + '.json' and value.get('done'):
                attempted = True
                raise OSError('journal confirmation unavailable')
            return write(path, value)

        with patch.object(storage, 'atomic_json', side_effect=fail_confirmation), patch.object(
                maintenance, 'maintain', return_value=[]):
            saved = runtime.publish(self.sa, operation_id, 't', run_id, **execution.finish_arguments(result))
        self.assertTrue(attempted)
        self.assertTrue(saved['committed'])
        self.assertEqual(saved['status'], 'succeeded')
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_successful_recovery_survives_an_io_error_in_the_next_plan(self):
        run = self.stop_before_finish()
        publish = runtime.publish

        def finish_before_plan_fails(*args, **options):
            saved = publish(*args, **options)
            planner.side_effect = OSError('next plan unavailable')
            return saved

        with patch.object(execution, 'plan', wraps=execution.plan) as planner, patch.object(
                runtime, 'publish', side_effect=finish_before_plan_fails):
            result = self.execute('retry')
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertTrue(result['next']['pending'])

    def test_successful_finish_uses_saved_notices_without_rereading_configuration(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        run_id = run['run_id']
        value = execution.worker_result(self.result_file(run_id), run)
        push = self.sa.push
        unavailable = GitFailure('Git reads stopped after push', dict(definite_rejection=False))

        def push_before_reads_fail(ref, candidate, expected, **options):
            answer = push(ref, candidate, expected, **options)
            if ref == self.sa.ref:
                enabled.side_effect = unavailable
            return answer

        with patch.object(signals, 'enabled', wraps=signals.enabled) as enabled, patch.object(
                self.sa, 'push', side_effect=push_before_reads_fail):
            saved = runtime.publish(self.sa, 'finish-' + run_id, 't', run_id, **execution.finish_arguments(value))
        self.assertEqual(saved['status'], 'succeeded')
        self.assertEqual(saved['notifications'], dict(delivered=0, blocked=[], needs_attention=False))
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_recovery_selection_keeps_the_run_when_another_caller_finishes_first(self):
        run = self.stop_before_finish()
        expected_steps = [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')]
        selection_id = execution.operation('retry', 'select', 0)
        receipt_path = f'{CONTROL}/operations/{selection_id}.json'
        push = self.sa.push
        raced = False

        def finish_before_selection(ref, candidate, expected, **options):
            nonlocal raced
            if not raced and ref == self.sa.ref and receipt_path in Snapshot(self.sa, candidate).entries:
                raced = True
                self.assertEqual(self.execute('winner')['steps'], expected_steps)
                raise KeyboardInterrupt
            return push(ref, candidate, expected, **options)

        with patch.object(self.sa, 'push', side_effect=finish_before_selection), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            with self.assertRaises(KeyboardInterrupt):
                self.execute('retry', force=True)
            self.assertEqual(self.execute('retry', force=True)['steps'], expected_steps)
        self.assertTrue(raced)
        self.assertEqual(self.execute('retry', force=True)['steps'], expected_steps)

    def test_admission_can_finish_a_run_that_stopped_after_selection(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        run_id = self.check_recovery_during_admission(self.sa)
        snapshot = self.sa.snapshot()
        selection_id = execution.operation('retry', 'select', 0)
        allocated = snapshot.metadata(f'{CONTROL}/operations/{selection_id}.json')['result']['run_id']
        maintenance.retire_metadata(self.sa, 't', run_id, apply=True)
        self.assertNotIn(f'{CONTROL}/operations/start-{allocated}.json', self.sa.snapshot().entries)

    def test_lease_admission_can_record_a_recovery_choice_without_granting_a_run(self):
        case = self.configured_lease()
        self.check_recovery_during_admission(case.c.sa)

    def test_concurrent_finish_returns_the_result_without_a_new_lease_clock_sample(self):
        case = self.configured_lease()
        store = case.c.sa
        push = store.push
        selection_id = execution.operation('retry', 'select', 0)
        raced = False

        def finish_before_admission_choice(ref, candidate, expected, **options):
            nonlocal raced
            if not raced and ref == store.ref:
                proposal = Snapshot(store, candidate)
                selection = proposal.json(f'{CONTROL}/operations/{selection_id}.json')
                if selection:
                    allocated = selection['result']['run_id']
                    admission = proposal.json(f'{CONTROL}/operations/start-{allocated}.json', {})
                    if admission.get('result', {}).get('finish_only'):
                        raced = True
                        winner = self.execute('winner', store=store)
                        self.assertEqual(winner['steps'][0]['outcome'], 'succeeded')
                        case.settings(clock_missing=True)
            return push(ref, candidate, expected, **options)

        with patch.object(store, 'push', side_effect=finish_before_admission_choice):
            self.check_recovery_during_admission(store)
        self.assertTrue(raced)

    def configured_lease(self):
        case = shared.LeaseCase()
        case.setUp()
        self.addCleanup(case.doCleanups)
        store = case.c.sa
        case.enable()
        runtime.edit_task(store, 'interface', 't', 2, interface=declaration())
        signals.enable(store, 'signals')
        main_io.migrate(store, 'main-inbox', drained=True)
        task_io.send(store, 'input', 't', 'one', 'work', {})
        return case

    def check_recovery_during_admission(self, store):
        start = runtime.start
        before_finish = 'Interrupted before finish'
        raced = False

        def stop_before_admission(*args, **options):
            nonlocal raced
            if not raced:
                raced = True
                with patch.object(runtime, 'publish', side_effect=TaskError(before_finish)), \
                        self.assertRaisesRegex(TaskError, before_finish):
                    self.execute('original', store=store)
            return start(*args, **options)

        with patch.object(runtime, 'start', side_effect=stop_before_admission):
            result = self.execute('retry', store=store, force=True)
        run, = runtime.list_runs(store.snapshot(), 't')
        expected_steps = [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')]
        self.assertEqual(result['steps'], expected_steps)
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            self.assertEqual(self.execute('retry', store=store, force=True)['steps'], expected_steps)
        return run['run_id']

    def test_recovered_selection_bounds_history_search_to_the_original_run(self):
        run = self.stop_before_finish()
        run_id = run['run_id']
        expected_steps = [dict(task_id='t', run_id=run_id, outcome='succeeded')]
        self.assertEqual(self.execute('retry')['steps'], expected_steps)
        maintenance.retire_metadata(self.sa, 't', run_id, apply=True)
        with patch.object(git_support, 'run_process', wraps=git_support.run_process) as commands:
            self.assertEqual(self.execute('retry')['steps'], expected_steps)
        searches = [call.args[0] for call in commands.call_args_list if '--full-history' in call.args[0]
                    and run_id in call.args[0][-1] and '/runs/' in call.args[0][-1]]
        self.assertTrue(searches)
        self.assertTrue(all('^' + run['definition_commit'] in args for args in searches), searches)

    def test_stopped_executor_with_an_invalid_artifact_keeps_inputs_pending(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}})
        work = self.result_file(run['run_id']).parent / 'work'
        link = work / run['data_path'] / 'link.txt'
        link.symlink_to('report.txt')
        decision = execution.plan(self.sa, ['t'])['decisions'][0]
        self.assertEqual((decision['ready'], decision['reason']), (False, 'invalid_executor_result'))
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            with self.assertRaises(execution.InvalidExecutorResult):
                self.execute('retry')
            self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'pending')
            link.unlink()
            result = self.execute('retry')
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_executor_finishes_remaining_inputs_when_another_runner_accepted_one(self):
        run = self.stop_before_finish(multi=True)
        rid = run['run_id']
        main_io.stage_results(self.sa, 't', rid, {k: {'status': 'succeeded'} for k in ('one', 'two')})
        self.start('other', store=self.sb)
        transact = self.sa.transact
        def accept_during_finish(op, request, apply, **options):
            if request['kind'] == 'run-finish':
                task_io.complete(self.sb, 'other-result', 't', 'other', 'one', {'status': 'failed'})
            return transact(op, request, apply, **options)
        with patch.object(self.sa, 'transact', side_effect=accept_during_finish), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = self.execute('new-id', force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=rid, outcome='succeeded')])
        snapshot = self.sb.snapshot()
        one, two = [snapshot.json(task_io.receipt_path('t', mid, snapshot)) for mid in ('one', 'two')]
        self.assertEqual((one['run_id'], one['result']), ('other', {'status': 'failed'}))
        self.assertEqual((two['run_id'], two['result']), (rid, {'status': 'succeeded'}))

    def test_explicit_finish_can_correct_only_inputs_before_its_candidate_is_sent(self):
        run = self.stop_before_finish()
        rid = run['run_id']
        results = {'one': {'status': 'succeeded'}}
        with patch.object(self.sa, 'transact', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            runtime.publish(self.sa, 'explicit-finish', 't', rid, outcome='succeeded', input_results=results)
        report = self.result_file(rid).parent / 'work' / run['data_path'] / 'report.txt'
        report.write_text('later edit')
        task_io.complete(self.sb, 'other-result', 't', rid, 'one', {'status': 'failed'})
        with self.assertRaisesRegex(TaskError, 'another publication'):
            runtime.publish(self.sa, 'explicit-finish', 't', rid, outcome='cancelled', input_results={})
        with patch.object(self.sa, 'push', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            runtime.publish(self.sa, 'explicit-finish', 't', rid, outcome='succeeded', input_results={})
        with self.assertRaisesRegex(TaskError, 'another publication'):
            runtime.publish(self.sa, 'explicit-finish', 't', rid, outcome='succeeded', input_results=results)
        runtime.publish(self.sa, 'explicit-finish', 't', rid, outcome='succeeded', input_results={})
        self.assertEqual(self.sb.snapshot().read(run['data_path'] + '/report.txt'), b'original report')

    def script(self, text):
        self.worker.write_text('#!' + sys.executable + '\n' + text)
        return self.worker

    def checker(self):
        path = self.base / 'installed-condition'
        path.write_text('#!' + sys.executable + '\nimport json,sys\nr=json.load(sys.stdin)\n'
                        'json.dump(dict(protocol=r["protocol"],request_id=r["request_id"],'
                        'ready=bool(r["inputs"]["signals"]),reason="saved_inputs"),sys.stdout)\n')
        path.chmod(0o700)
        return str(path)

    def test_interface_edit_is_revisioned_and_old_tasks_are_manual(self):
        self.add()
        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'manual_only')
        runtime.edit_task(self.sa, 'declare', 't', 1, interface=declaration())
        self.assertEqual(runtime.load_task(self.sb.snapshot(), 't')[0]['interface'], declaration())
        with self.assertRaisesRegex(TaskError, 'changed'):
            runtime.edit_task(self.sb, 'stale', 't', 1, interface=declaration())
        invalid = declaration(); invalid['signals']['reads'] = [{'consumer': 'other'}]
        with self.assertRaises(TaskError):
            interfaces.validate(invalid)

    def test_check_is_read_only_and_unknown_messages_remain_pending(self):
        self.setup_tasks(); self.send(kind='unsupported')
        before = self.sa.fetch()
        plan = execution.plan(self.sb, ['t'])
        self.assertEqual(self.sa.fetch(), before)
        self.assertEqual(plan['decisions'][0]['ignored_message_ids'], ['one'])
        result = self.execute()
        self.assertEqual(result['steps'], [])
        self.assertEqual(len(task_io.pending(self.sb, 't')['messages']), 1)

    def test_single_entrypoint_prepares_supervises_finishes_and_replays_across_clones(self):
        self.setup_tasks(); self.send()
        result = self.execute()
        run_id = result['steps'][0]['run_id']
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertEqual(task_io.pending(self.sb, 't')['messages'], [])
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 't', run_id)[2]['publication_count'], 2)
        self.assertEqual(self.execute(store=self.sb)['steps'], result['steps'])
        with self.assertRaisesRegex(TaskError, 'another request'):
            self.execute(force=True)

    def test_completed_step_survives_a_network_failure_during_next_work_planning(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        publish, snapshot = runtime.publish, self.sa.snapshot
        published = False

        def finish(*args, **kwargs):
            nonlocal published
            result = publish(*args, **kwargs)
            published = True
            return result

        def unavailable():
            if published:
                raise GitFailure('next work unavailable', {'operation': 'fetch', 'definite_rejection': False})
            return snapshot()

        with patch.object(runtime, 'publish', side_effect=finish), patch.object(self.sa, 'snapshot', side_effect=unavailable):
            result = self.execute()
        self.assertFalse(result['needs_attention'])
        self.assertTrue(result['next']['pending'])
        self.assertIsNone(result['next']['commit'])
        run, = runtime.list_runs(self.sb.snapshot(), 't')
        self.assertEqual((result['steps'][0]['outcome'], run['status']), ('succeeded', 'succeeded'))
        with patch.object(execution, 'plan', side_effect=TaskError('condition adapter unavailable')), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            replay = self.execute()
        self.assertTrue(replay['next']['pending'])
        self.assertEqual(replay['steps'], result['steps'])

    def test_next_trigger_retries_one_missing_finish_without_relaunch(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        push = self.sa.push
        sent = []
        def miss_finish(ref, candidate, expected, **kwargs):
            if ref == self.sa.ref and candidate and self.git(self.a, 'show', '-s', '--format=%s', candidate).startswith('Task operation run-finish '):
                sent.append(candidate)
                return
            return push(ref, candidate, expected, **kwargs)
        with patch.object(lifecycle, 'execute', wraps=lifecycle.execute) as launch:
            with patch.object(self.sa, 'push', side_effect=miss_finish):
                first = self.execute('first')
            self.assertEqual(len(sent), 1)
            self.assertEqual(first['steps'][0]['outcome'], 'succeeded')
            self.assertEqual(first['pending_tasks'], ['t'])
            self.assertFalse(first['needs_attention'])
            self.assertEqual(execution.plan(self.sb, ['t'])['decisions'][0]['reason'], 'busy')
            choice = execution.plan(self.sa, ['t'])['decisions'][0]
            self.assertEqual(choice['reason'], 'finish_pending')
            path = self.result_file(choice['finish_run_id'])
            original = json.loads(path.read_text())
            atomic_json(path, dict(original, summary='different request'))
            self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'finish_pending')
            path.unlink()
            result = self.execute('new-trigger')
        launch.assert_called_once()
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=choice['finish_run_id'], outcome='succeeded')])
        self.assertEqual(result['next']['decisions'][0]['reason'], 'inbox_empty')
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 't', choice['finish_run_id'])[2]['summary'], original['summary'])

    def test_pending_finish_uses_its_original_result_before_inspecting_new_input(self):
        self.setup_tasks('t', 'other')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        with patch.object(runtime, 'publish', side_effect=TaskError('finish interrupted')), self.assertRaisesRegex(TaskError, 'interrupted'):
            self.execute('original', completion_contracts={'t': {'required': ['git'], 'context': {}}})
        choice = execution.plan(self.sa, ['t'])['decisions'][0]
        run_id = choice['finish_run_id']
        path = self.result_file(run_id)
        valid = path.read_bytes()
        wrong = json.loads(valid)
        wrong['task_id'] = 'another-task'
        path.write_text(json.dumps(wrong))
        self.send(task='other', mid='two')
        def readiness():
            return [(item['ready'], item['reason']) for item in execution.plan(self.sa, ['t', 'other'])['decisions']]
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        path.unlink()
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        with self.assertRaisesRegex(execution.InvalidExecutorResult, 'missing or invalid'):
            self.execute('next-trigger')
        malformed = json.loads(valid)
        malformed['completion']['steps']['git']['status'] = []
        path.write_text(json.dumps(malformed))
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        missing = json.loads(valid)
        missing.pop('completion')
        path.write_text(json.dumps(missing))
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        path.write_text(json.dumps(dict(json.loads(valid), input_results={'absent': {'status': 'succeeded'}})))
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        invalid_text = {'one': {'status': 'succeeded', 'detail': chr(0xD800)}}
        path.write_text(json.dumps(dict(json.loads(valid), input_results=invalid_text)))
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        path.write_bytes(valid)
        marker = runtime.local_state(self.sa, 't', run_id).with_suffix('.execution.json')
        original_marker = marker.read_bytes()
        for invalid_marker in ('[]', '{'):
            marker.write_text(invalid_marker)
            self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        marker.write_bytes(original_marker)
        state = runtime.local_state(self.sa, 't', run_id)
        original_state = state.read_bytes()
        state.unlink()
        self.assertEqual(readiness(), [(False, 'invalid_executor_result'), (True, 'inputs_ready')])
        with self.assertRaisesRegex(execution.InvalidExecutorResult, 'missing or invalid'):
            self.execute('next-trigger')
        state.write_bytes(original_state)
        read_inputs = execution.inputs
        def break_later_inputs(store, snapshot, task_id, interface):
            if runtime.load_run(snapshot, task_id, run_id)[2]['status'] == 'running':
                raise TaskError('invalid later input')
            return read_inputs(store, snapshot, task_id, interface)
        with patch.object(execution, 'inputs', side_effect=break_later_inputs), patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            self.assertEqual(self.execute('next-trigger')['steps'][0]['outcome'], 'succeeded')

    def test_pause_requires_durable_admission_control(self):
        self.setup_tasks()
        self.send()
        with patch.object(self.sa, 'push', return_value=None), patch('time.sleep'), self.assertRaisesRegex(TaskError, 'readback failed'):
            runtime.edit_task(self.sa, 'pause', 't', 1, status='paused')
        self.assertEqual(runtime.load_task(self.sb.snapshot(), 't')[0]['status'], 'open')
        runtime.edit_task(self.sa, 'pause', 't', 1, status='paused')
        self.assertEqual(execution.plan(self.sb, ['t'])['decisions'][0]['reason'], 'paused')

    def test_concurrent_finisher_can_close_between_selection_and_replay(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        with patch.object(runtime, 'publish', side_effect=TaskError('finish interrupted')), self.assertRaisesRegex(TaskError, 'interrupted'):
            self.execute('original')
        select = execution.select
        stopped_result = execution.stopped_result
        selected = False
        def follow_selection(*args, **kwargs):
            nonlocal selected
            choice = select(*args, **kwargs)
            selected = args[1] == 'first' and choice.get('finish_only', False)
            return choice
        def finish_concurrently(*args, **options):
            nonlocal selected
            path = stopped_result(*args, **options)
            if selected:
                selected = False
                self.assertFalse(self.execute('second')['needs_attention'])
            return path
        with patch.object(execution, 'select', side_effect=follow_selection), patch.object(
                execution, 'stopped_result', side_effect=finish_concurrently), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = self.execute('first')
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertFalse(result['needs_attention'])

    def test_concurrent_rebased_finish_is_the_same_operation(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        publish = runtime.publish
        first = True
        def race(store, operation_id, task_id, run_id, **kwargs):
            nonlocal first
            if not first:
                return publish(store, operation_id, task_id, run_id, **kwargs)
            first = False
            with patch.object(store, 'push', return_value=None):
                saved = publish(store, operation_id, task_id, run_id, **kwargs)
            self.assertFalse(self.execute('second')['needs_attention'])
            self.assertFalse(store.contains(store.snapshot().commit, saved['authority_commit']))
            return saved
        with patch.object(runtime, 'publish', side_effect=race):
            result = self.execute('first')
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertFalse(result['needs_attention'])

    def test_recovery_superseding_an_unaccepted_finish_reports_the_actual_outcome(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        publish = runtime.publish
        def lose_finish(store, operation_id, task_id, run_id, **kwargs):
            with patch.object(store, 'push', return_value=None):
                saved = publish(store, operation_id, task_id, run_id, **kwargs)
            runtime.recover(self.sb, 'stop', task_id, run_id, stopped=True, settled=True,
                            evidence='fixture:process exited and finish not accepted')
            sync.side_effect = TaskError('next notification unavailable')
            return saved
        with patch.object(signals, 'sync', wraps=signals.sync) as sync, patch.object(
                runtime, 'publish', side_effect=lose_finish):
            result = self.execute()
        self.assertEqual(result['reason'], 'finish_superseded')
        self.assertTrue(result['next']['pending'])
        self.assertEqual(result['steps'][0]['outcome'], 'lost')
        self.assertTrue(result['needs_attention'])
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            replay = self.execute()
        self.assertEqual(replay['steps'][0]['outcome'], 'lost')
        self.assertTrue(replay['needs_attention'])

    def test_next_notification_commit_includes_a_concurrent_terminal_outcome(self):
        from task_main_inbox_test import interface, signal

        self.setup_tasks()
        self.add('source', interface=interface())
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.start('prior', task='source')
        self.prepare('prior', task='source')
        signals.put(self.sa, 'source', 'prior', signal())
        runtime.publish(self.sa, 'publish-prior', 'source', 'prior', outcome='succeeded')
        self.send()
        publish, sync = runtime.publish, signals.sync

        def lose_finish(store, operation_id, task_id, run_id, **kwargs):
            with patch.object(store, 'push', return_value=None):
                saved = publish(store, operation_id, task_id, run_id, **kwargs)
            signals.subscribe(self.sb, 'late', 'source', 't', signal_id='data-a', initial='current')

            def recover_after_delivery(store, **options):
                self.assertEqual(sync(self.sb, **options)['delivered'], 1)
                runtime.recover(self.sb, 'stop', task_id, run_id, stopped=True, settled=True, evidence='fixture')
                task_io.send(self.sb, 'late-work', 't', 'after-receipt', 'work', {})
                return sync(store, **options)
            notify.side_effect = recover_after_delivery
            return saved

        with patch.object(signals, 'sync', wraps=sync) as notify, patch.object(runtime, 'publish', side_effect=lose_finish):
            result = self.execute()
        self.assertNotEqual(result['next']['commit'], result['notifications']['authority_commit'])
        self.assertEqual(result['next']['commit'], result['notifications']['snapshot_commit'])
        self.assertIn('after-receipt', result['next']['decisions'][0]['message_ids'])
        self.assertEqual(result['notifications']['delivered'], 1)
        self.assertEqual(result['steps'][0]['outcome'], 'lost')
        self.assertEqual(result['reason'], 'finish_superseded')
        self.assertTrue(result['needs_attention'])

    def test_saved_selection_bounds_start_for_a_stable_caller_id_from_another_clone(self):
        self.setup_tasks(); self.send()
        with patch.object(runtime, 'start', side_effect=TaskError('Interrupted before admission')), \
                self.assertRaisesRegex(TaskError, 'Interrupted before admission'):
            self.execute('stable')
        start = runtime.start
        def admit(store, operation_id, *args, **kwargs):
            with patch.object(git_support, 'run_process', wraps=git_support.run_process) as commands:
                run = start(store, operation_id, *args, **kwargs)
            self.assertEqual(fixtures.unbounded_receipt_searches(commands, operation_id), [])
            return run
        with patch.object(runtime, 'start', side_effect=admit):
            result = self.execute('stable', store=self.sb)
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertEqual(self.execute('stable')['steps'], result['steps'])

    def test_completed_selection_replays_without_a_new_lease_check(self):
        self.setup_tasks(); self.send()
        expected = self.execute('saved')['steps']
        run_id = expected[0]['run_id']
        maintenance.retire_metadata(self.sa, 't', run_id, apply=True)
        self.assertNotIn(runtime.run_path('t', run_id) + '/run.json', self.sa.snapshot().entries)
        self.move_task('tasks/t-renamed')
        guard = leases.guard
        def unavailable_for_new_admission(store, snapshot, request):
            if request['kind'] == 'run-start':
                raise TaskError('Trusted clock unavailable for a new admission')
            return guard(store, snapshot, request)
        with patch.object(leases, 'guard', side_effect=unavailable_for_new_admission), \
                patch.object(git_support, 'run_process', wraps=git_support.run_process) as commands:
            self.assertEqual(self.execute('saved', store=self.sb)['steps'], expected)
        searches = [call.args[0] for call in commands.call_args_list if '--full-history' in call.args[0]
                    and (run_id in call.args[0][-1] or call.args[0][-1] == ':(glob)tasks/*/task.json')]
        self.assertTrue(searches)
        self.assertTrue(all(any(arg.startswith('^') for arg in args) for args in searches), searches)
        self.assertNotIn(run_id, self.sb.issued_ids)

    def test_resumed_selection_never_adopts_another_start_with_the_same_run_id(self):
        self.setup_tasks(); self.send()
        with patch.object(runtime, 'start', side_effect=TaskError('Interrupted before start')), \
                self.assertRaisesRegex(TaskError, 'Interrupted before start'):
            self.execute('saved')
        selection_id = execution.operation('saved', 'select', 0)
        choice = self.sa.snapshot().metadata(f'{CONTROL}/operations/{selection_id}.json')['result']
        run_id = choice['run_id']
        foreign = runtime.start(self.sb, 'another-start', 't', 'another-runner', run_id=run_id)
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('Launched another run')), \
                self.assertRaisesRegex(TaskError, 'Run ID already exists'):
            self.execute('saved')
        current = runtime.check(self.sb, 't', run_id)
        self.assertEqual(current['generation'], foreign['generation'])
        self.assertEqual(current['runner_id'], 'another-runner')
        self.assertNotIn('execution_claim', current)

    def test_conflicting_late_notice_does_not_block_an_original_finish(self):
        from task_main_inbox_test import interface, signal

        self.setup_tasks('t', 'other')
        self.add('source', interface=interface())
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        with patch.object(runtime, 'publish', side_effect=TaskError('finish interrupted')), self.assertRaises(TaskError):
            self.execute('original')
        original = execution.plan(self.sa, ['t'])['decisions'][0]['finish_run_id']
        self.start('prior', task='source')
        self.prepare('prior', task='source')
        signals.put(self.sa, 'source', 'prior', signal())
        runtime.publish(self.sa, 'publish-prior', 'source', 'prior', outcome='succeeded')
        for consumer in ('other', 't'):
            signals.subscribe(self.sb, 'late-' + consumer, 'source', consumer, signal_id='data-a', initial='current')
            changes, _ = signals.delivery_changes(self.sb.snapshot(), participant=consumer)
            notice = json.loads(next(iter(changes.values())))
            task_io.send(self.sb, 'conflict-' + consumer, consumer, notice['id'], 'conflict', {})
        with self.assertRaises(task_io.MessageConflict):
            signals.sync(self.sb)
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            with patch.object(runtime, 'publish', side_effect=TaskError('reached original finish')):
                with self.assertRaisesRegex(TaskError, 'reached original finish'):
                    self.execute('original')
            result = self.execute('resume')
            self.assertEqual(self.execute('original')['steps'], result['steps'])
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=original, outcome='succeeded')])
        self.assertTrue(result['next']['pending'])
        for consumer in ('other', 't'):
            self.assertEqual([m['kind'] for m in task_io.pending(self.sb, consumer)['messages']], ['conflict'])

    def test_next_plan_uses_the_commit_that_delivered_a_late_subscription(self):
        from task_main_inbox_test import interface, signal

        self.setup_tasks('t')
        self.add('source', interface=interface())
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.start('prior', task='source')
        self.prepare('prior', task='source')
        signals.put(self.sa, 'source', 'prior', signal())
        runtime.publish(self.sa, 'publish-prior', 'source', 'prior', outcome='succeeded')
        self.send()
        publish = runtime.publish

        def subscribe_after_finish(*args, **kwargs):
            saved = publish(*args, **kwargs)
            signals.subscribe(self.sb, 'subscribe-existing', 'source', 't', signal_id='data-a', initial='current')
            return saved

        with patch.object(runtime, 'publish', side_effect=subscribe_after_finish):
            result = self.execute()
        self.assertEqual(result['notifications']['delivered'], 1)
        self.assertEqual(result['pending_tasks'], ['t'])
        self.assertEqual(result['next']['commit'], result['notifications']['authority_commit'])
        self.assertEqual(result['next']['decisions'], execution.plan(self.sb, ['t'])['decisions'])

    def test_signal_delivery_never_launches_consumers(self):
        self.setup_tasks('a', 'b', 'excluded')
        signals.subscribe(self.sa, 'subscribe-b', 'a', 'b')
        signals.subscribe(self.sa, 'subscribe-excluded', 'a', 'excluded')
        self.send('a')
        first = self.execute(tasks=['a'])
        self.assertEqual([s['task_id'] for s in first['steps']], ['a'])
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 'b'), [])
        second = self.execute('next', tasks=['b'])
        self.assertEqual([s['task_id'] for s in second['steps']], ['b'])
        self.assertEqual(len(task_io.pending(self.sa, 'excluded')['messages']), 1)
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 'excluded'), [])

    def test_each_caller_invocation_admits_exactly_one_task(self):
        self.setup_tasks('a', 'b'); self.send('a'); self.send('b')
        with self.assertRaisesRegex(TaskError, 'exactly one task'):
            self.execute(tasks=['a', 'b'])
        steps = self.execute(tasks=['a'])['steps'] + self.execute('second', tasks=['b'])['steps']
        self.assertNotEqual(steps[0]['run_id'], steps[1]['run_id'])
        for step in steps:
            run = runtime.load_run(self.sb.snapshot(), step['task_id'], step['run_id'])[2]
            self.assertIn('execution_claim', run)
            self.assertEqual(run['status'], 'succeeded')

    def test_conditions_use_fixed_signals_and_execute_once(self):
        self.setup_tasks('a', 'b')
        runtime.edit_task(self.sa, 'condition', 'b', 1,
                          interface=declaration('condition', inbox=[], reads=[{'type': 'report', 'task_id': 'a'}]))
        checker = self.checker()
        self.assertFalse(execution.plan(self.sa, ['b'], condition_adapter=checker)['decisions'][0]['ready'])
        self.send('a')
        self.execute(tasks=['a'])
        result = self.execute('consumer', tasks=['b'], condition_adapter=checker)
        self.assertEqual([s['task_id'] for s in result['steps']], ['b'])
        decision = result['next']['decisions'][0]
        self.assertEqual(decision['reason'], 'already_executed')
        self.assertEqual(decision['signals'][0]['sha256'], signals.catalog(self.sa.snapshot(), 'a')['report']['sha256'])

    def test_missing_condition_adapter_and_unbound_response_never_admit(self):
        self.add(interface=declaration('condition'))
        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'condition_adapter_required')
        checker = Path(self.checker())
        checker.write_text('#!' + sys.executable + '\nprint("{\\"ready\\":true}")\n')
        with self.assertRaisesRegex(TaskError, 'bind'):
            self.execute(condition_adapter=str(checker))
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 't'), [])

    def test_force_is_first_task_only_and_does_not_override_pause(self):
        self.add('a'); self.add('b')
        plan = execution.plan(self.sa, ['a', 'b'], force=True)
        self.assertEqual([r['ready'] for r in plan['decisions']], [True, False])
        runtime.edit_task(self.sa, 'pause', 'a', 1, status='paused')
        self.assertEqual(execution.plan(self.sa, ['a'], force=True)['decisions'][0]['reason'], 'paused')

    def test_nonzero_exit_preserves_slot_and_does_not_chain(self):
        self.setup_tasks('a', 'b'); self.send('a'); self.send('b')
        self.script('import sys\nsys.exit(7)\n')
        result = self.execute(tasks=['a'])
        self.assertTrue(result['needs_attention'])
        self.assertEqual(result['reason'], 'executor_failed_or_interrupted')
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 'b'), [])
        self.assertEqual(len(task_io.pending(self.sa, 'a')['messages']), 1)
        self.assertEqual(self.execute(tasks=['a'])['reason'], result['reason'])
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            fresh = self.execute('fresh', tasks=['a'])
        self.assertTrue(fresh['needs_attention'])
        self.assertEqual(fresh['reason'], result['reason'])
        decision = fresh['next']['decisions'][0]
        self.assertFalse(decision['ready'])
        self.assertEqual(decision['reason'], result['reason'])
        self.assertEqual(execution.plan(self.sb, ['a'])['decisions'][0]['reason'], 'busy')

    def test_original_and_new_execution_ids_report_the_same_bound_interruption(self):
        self.setup_tasks()
        self.send()
        self.worker.write_text('invalid executable format')
        with self.assertRaises(OSError):
            self.execute('original')
        run, = runtime.list_runs(self.sa.snapshot(), 't')
        marker = runtime.local_state(self.sa, 't', run['run_id']).with_suffix('.execution.json')
        stopped = json.loads(marker.read_text())
        self.assertEqual(stopped['phase'], 'interrupted')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            for caller in ('original', 'new'):
                result = self.execute(caller)
                self.assertEqual(result['reason'], 'executor_failed_or_interrupted')
                self.assertTrue(result['needs_attention'])
            atomic_json(marker, dict(stopped, launch_id='another-launch'))
            self.assertEqual(self.execute('original')['reason'], 'execution_outcome_unknown')

    def test_stopped_executor_does_not_block_another_runner_using_a_free_slot(self):
        self.add(max_runners=2, interface=declaration('manual'))
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        working_program = self.worker.read_bytes()
        self.script('import sys\nsys.exit(7)\n')
        first = self.execute('original', force=True)
        self.assertEqual(first['reason'], 'executor_failed_or_interrupted')
        original = first['steps'][0]['run_id']
        self.worker.write_bytes(working_program)
        second = execution.execute(self.sa, 'another-invocation', ['t'], 'second-runner', str(self.worker), force=True)
        self.assertEqual(second['steps'][0]['outcome'], 'succeeded')
        self.assertNotEqual(second['steps'][0]['run_id'], original)
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 't', original)[2]['status'], 'running')

    def test_new_runner_recovers_a_stopped_executor_even_with_a_free_slot(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}}, multi=True)
        report = self.result_file(run['run_id']).parent / 'work' / run['data_path'] / 'report.txt'
        blob = self.git(self.a, 'hash-object', str(report))
        self.assertEqual(git_support.git(self.a, 'cat-file', '--batch-check', input=blob + '\n'), blob + ' missing')
        with patch.dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1'):
            decision = execution.plan(self.sa, ['t'], force=True, runner='new-runner')['decisions'][0]
        self.assertEqual(decision['reason'], 'finish_pending')
        self.assertEqual(git_support.git(self.a, 'cat-file', '--batch-check', input=blob + '\n'), blob + ' missing')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = execution.execute(self.sa, 'retry', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_unpublishable_artifact_path_leaves_a_free_slot_for_a_different_runner(self):
        run = self.stop_before_finish(multi=True)
        work = self.result_file(run['run_id']).parent / 'work'
        (work / run['data_path'] / 'report\tpart.txt').write_text('unpublishable path')
        owner = execution.plan(self.sa, ['t'], force=True, runner='worker')['decisions'][0]
        available = execution.plan(self.sa, ['t'], force=True, runner='new-runner')['decisions'][0]
        self.assertEqual(owner['reason'], 'invalid_executor_result')
        self.assertEqual(available['reason'], 'explicit_request')
        result = execution.execute(self.sa, 'new', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertNotEqual(result['steps'][0]['run_id'], run['run_id'])
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 't', run['run_id'])[2]['status'], 'running')

    def test_recovery_io_failure_does_not_start_a_worker_in_a_free_slot(self):
        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}}, multi=True)
        with patch.object(main_io, 'preview_store', side_effect=OSError('preview unavailable')), patch.object(
                lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            with self.assertRaisesRegex(OSError, 'preview unavailable'):
                execution.execute(self.sa, 'retry', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'pending')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = execution.execute(self.sa, 'retry', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_recovery_preserves_a_signal_added_by_another_run(self):
        from task_main_inbox_test import signal

        run = self.stop_before_finish(input_results={'one': {'status': 'succeeded'}}, multi=True)
        signals.put(self.sa, 't', run['run_id'], dict(signal('data-a'), task_id='t'))
        self.start('other', store=self.sb)
        self.prepare('other', store=self.sb)
        signals.put(self.sb, 't', 'other', dict(signal('data-b'), task_id='t'))
        runtime.publish(self.sb, 'finish-other', 't', 'other', outcome='succeeded')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = execution.execute(self.sa, 'retry', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(set(signals.catalog(self.sb.snapshot(), 't')), {'data-a', 'data-b'})
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_recovered_run_notification_uses_the_signal_value_it_confirmed(self):
        from task_main_inbox_test import interface, signal

        self.add('t', max_runners=2, interface=dict(interface(), readiness='manual'))
        self.add('watcher')
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.start('seed')
        self.prepare('seed')
        original_value = dict(signal(), task_id='t')
        signals.put(self.sa, 't', 'seed', original_value)
        runtime.publish(self.sa, 'finish-seed', 't', 'seed', outcome='succeeded')
        signals.subscribe(self.sa, 'watch-run', 't', 'watcher', signal_id='data-a', on='run')
        self.send()
        self.script("""import json, sys
from pathlib import Path
context = json.loads(Path(sys.argv[1]).read_text())
result = {key: context['run'][key] for key in ('task_id', 'run_id', 'generation')}
result.update(protocol=context['protocol'], outcome='succeeded', summary='done',
              input_results={'one': {'status': 'succeeded'}})
Path(context['result_path']).write_text(json.dumps(result))
""")
        with patch.object(runtime, 'publish', side_effect=TaskError('before finish')), self.assertRaisesRegex(
                TaskError, 'before finish'):
            self.execute('original', force=True)
        run, = [run for run in runtime.list_runs(self.sa.snapshot(), 't') if run['status'] == 'running']
        run_id = run['run_id']
        signals.put(self.sa, 't', run_id, original_value)
        signals.put(self.sa, 't', run_id, dict(signal('data-b'), task_id='t'))
        self.start('other', store=self.sb)
        self.prepare('other', store=self.sb)
        signals.put(self.sb, 't', 'other', dict(signal(value=2), task_id='t'))
        runtime.publish(self.sb, 'finish-other', 't', 'other', outcome='succeeded')

        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = execution.execute(self.sa, 'retry', ['t'], 'new-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run_id, outcome='succeeded')])
        snapshot = self.sb.snapshot()
        current = signals.catalog(snapshot, 't')['data-a']['value']
        notices = task_io.pending(self.sb, 'watcher')['messages']
        self.assertEqual({m['payload']['run_id']: m['payload']['signal'] for m in notices},
                         {'other': current, run_id: original_value})
        self.assertEqual(current['revision'], 2)
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_full_slots_recover_the_stopped_run_owned_by_the_runner(self):
        first = self.stop_before_finish(multi=True)
        self.script("""import json, sys
from pathlib import Path
context = json.loads(Path(sys.argv[1]).read_text())
run = context['run']
result = {key: run[key] for key in ('task_id', 'run_id', 'generation')}
result.update(protocol=context['protocol'], outcome='failed', summary='could not complete')
Path(context['result_path']).write_text(json.dumps(result))
""")
        marker = runtime.local_state(self.sa, 't', first['run_id']).with_suffix('.execution.json')
        held = marker.rename(marker.with_suffix('.held'))
        try:
            # The second runner was admitted before the first exit was observable.
            with patch.object(runtime, 'publish', side_effect=TaskError('before finish')), self.assertRaisesRegex(
                    TaskError, 'before finish'):
                execution.execute(self.sa, 'second', ['t'], 'second-runner', str(self.worker), force=True)
        finally:
            held.rename(marker)
        runs = runtime.list_runs(self.sb.snapshot(), 't')
        second, = [run for run in runs if run['runner_id'] == 'second-runner']
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = execution.execute(self.sa, 'retry', ['t'], 'second-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=second['run_id'], outcome='failed')])
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 't', first['run_id'])[2]['status'], 'running')

    def test_conflicting_original_finish_leaves_the_free_slot_for_another_runner(self):
        self.add(max_runners=2, interface=declaration('manual'))
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.script("""import json, sys
from pathlib import Path
context = json.loads(Path(sys.argv[1]).read_text())
run = context['run']
if run['runner_id'] == 'worker':
    data = Path(context['workspace']) / run['data_path']
    data.mkdir(parents=True, exist_ok=True)
    (data / 'shared.txt').write_text('original')
result = {key: run[key] for key in ('task_id', 'run_id', 'generation')}
result.update(protocol=context['protocol'], outcome='succeeded', summary='done')
Path(context['result_path']).write_text(json.dumps(result))
""")
        with patch.object(runtime, 'publish', side_effect=TaskError('stopped before finish')), self.assertRaises(TaskError):
            self.execute('original', force=True)
        original, = runtime.list_runs(self.sb.snapshot(), 't')
        self.start('competing', store=self.sb)
        work = self.prepare('competing', store=self.sb)
        path = original['data_path'] + '/shared.txt'
        (work / path).parent.mkdir(parents=True, exist_ok=True)
        (work / path).write_text('competing')
        runtime.publish(self.sb, 'finish-competing', 't', 'competing', outcome='succeeded')
        plan = execution.plan(self.sa, ['t'], force=True, runner='fresh-runner')
        self.assertEqual(plan['decisions'][0]['reason'], 'explicit_request')
        with self.assertRaisesRegex(TaskError, 'Concurrent output'):
            self.execute('retry-original', force=True)
        plan = execution.plan(self.sa, ['t'], force=True, runner='fresh-runner')
        self.assertEqual(plan['decisions'][0]['reason'], 'explicit_request')
        result = execution.execute(self.sa, 'independent', ['t'], 'fresh-runner', str(self.worker), force=True)
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        snapshot = self.sb.snapshot()
        self.assertEqual(snapshot.read(path), b'competing')
        self.assertEqual(runtime.load_run(snapshot, 't', original['run_id'])[2]['status'], 'running')

    def test_unrecognized_input_can_be_corrected_before_the_original_finish_is_sent(self):
        self.setup_tasks()
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        self.script('import json, sys\nfrom pathlib import Path\n'
                    'c = json.loads(Path(sys.argv[1]).read_text())\n'
                    'r = {k: c["run"][k] for k in ("task_id","run_id","generation")}\n'
                    'r.update(protocol=c["protocol"], outcome="succeeded", summary="done", '
                    'input_results={"missing": {"status": "succeeded"}})\n'
                    'Path(c["result_path"]).write_text(json.dumps(r))\n')
        with self.assertRaisesRegex(TaskError, 'not present'):
            self.execute('original')
        run, = runtime.list_runs(self.sa.snapshot(), 't')
        self.assertEqual(run['status'], 'running')
        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'invalid_executor_result')
        original = self.sa.local / 'publications' / ('finish-' + run['run_id'] + '.json')
        self.assertFalse(original.exists())
        path = self.sa.local / 'executions' / digest('original') / '0/result.json'
        result = json.loads(path.read_text())
        result['input_results'] = {'one': {'status': 'succeeded'}}
        atomic_json(path, result)
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            done = self.execute('corrected')
        self.assertEqual(done['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(task_io.pending(self.sb, 't')['messages'], [])

    def test_repaired_required_output_can_finish_with_ignored_scratch_files(self):
        from task_main_inbox_test import interface, signal

        self.add('t', interface=interface(required=True))
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        self.script('import json, sys\nfrom pathlib import Path\n'
                    'c = json.loads(Path(sys.argv[1]).read_text())\n'
                    'r = {k: c["run"][k] for k in ("task_id","run_id","generation")}\n'
                    'r.update(protocol=c["protocol"], outcome="succeeded", summary="done")\n'
                    'Path(c["result_path"]).write_text(json.dumps(r))\n')
        with self.assertRaisesRegex(TaskError, 'Required output signal'):
            self.execute()
        row = execution.plan(self.sa, ['t'])['decisions'][0]
        self.assertEqual((row['ready'], row['reason']), (False, 'invalid_executor_result'))
        run, = runtime.list_runs(self.sa.snapshot(), 't')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            with self.assertRaises(execution.InvalidExecutorResult):
                self.execute('fresh')
            relative = signals.put(self.sa, 't', run['run_id'], dict(signal(), task_id='t'))['path']
            (self.a / '.git/info/exclude').write_text('scratch.json\n')
            workspace = self.result_file(run['run_id']).parent / 'work'
            (workspace / relative).with_name('scratch.json').write_text('ignored scratch')
            done = self.execute('fresh')
        self.assertEqual(done['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])

    def test_invalid_output_is_repairable_before_a_finish_is_prepared(self):
        from task_main_inbox_test import interface, signal

        self.add('t', interface=interface(required=True))
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        self.script("""import json, sys
from pathlib import Path
context = json.loads(Path(sys.argv[1]).read_text())
result = {key: context['run'][key] for key in ('task_id', 'run_id', 'generation')}
result.update(protocol=context['protocol'], outcome='succeeded', summary='done',
              input_results={'one': {'status': 'succeeded'}})
Path(context['result_path']).write_text(json.dumps(result))
""")
        with patch.object(runtime, 'publish', side_effect=TaskError('stopped before finish')), self.assertRaises(TaskError):
            self.execute('original')
        run, = runtime.list_runs(self.sa.snapshot(), 't')
        rid = run['run_id']
        op = 'finish-' + rid
        state = json.loads(runtime.local_state(self.sa, 't', rid).read_text())
        work = Path(state['path'])
        args = execution.finish_arguments(execution.worker_result(work.parent / 'result.json', run))
        output = dict(signal(), task_id='t')
        target = work / signals.put(self.sa, 't', rid, output)['path']
        target.write_text(json.dumps(dict(signal(value=2), task_id='t')))
        saved = self.sa.local / 'publications' / (op + '.json')
        journal = self.sa.local / 'operations' / (op + '.json')

        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'invalid_executor_result')
        with self.assertRaisesRegex(TaskError, 'Confirmed signal changed'):
            runtime.publish(self.sa, op, 't', rid, **args)
        self.assertFalse(saved.exists())
        self.assertFalse(journal.exists())
        target.unlink()
        signals.put(self.sa, 't', rid, output)
        self.assertEqual(execution.plan(self.sa, ['t'])['decisions'][0]['reason'], 'finish_pending')
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            done = self.execute('fresh')
        self.assertEqual(done['steps'], [dict(task_id='t', run_id=rid, outcome='succeeded')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_unconfirmed_optional_signal_keeps_stopped_executor_ineligible(self):
        from task_main_inbox_test import interface, signal

        self.add('t', interface=interface())
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'main-inbox', drained=True)
        self.send()
        output = dict(signal(), task_id='t')
        self.script("""import json, sys
from pathlib import Path
context = json.loads(Path(sys.argv[1]).read_text())
run = context['run']
target = Path(context['workspace']) / run['data_path'] / 'signals/data-a.json'
target.parent.mkdir(parents=True, exist_ok=True)
target.write_text(json.dumps(""" + repr(output) + """))
result = {key: run[key] for key in ('task_id', 'run_id', 'generation')}
result.update(protocol=context['protocol'], outcome='succeeded', summary='done',
              input_results={'one': {'status': 'succeeded'}})
Path(context['result_path']).write_text(json.dumps(result))
""")
        with self.assertRaisesRegex(TaskError, 'Publish signals through signal put'):
            self.execute('original')
        run, = runtime.list_runs(self.sa.snapshot(), 't')
        row = execution.plan(self.sa, ['t'])['decisions'][0]
        self.assertEqual((row['ready'], row['reason']), (False, 'invalid_executor_result'))
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'pending')
        target = self.result_file(run['run_id']).parent / 'work' / run['data_path'] / 'signals/data-a.json'
        target.unlink()
        signals.put(self.sa, 't', run['run_id'], output)
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')):
            result = self.execute('retry')
        self.assertEqual(result['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        self.assertEqual(task_io.status(self.sb, 't', 'one')['status'], 'succeeded')

    def test_successful_process_without_bound_result_cannot_finish(self):
        self.setup_tasks(); self.send(); self.script('pass\n')
        with self.assertRaisesRegex(TaskError, 'result file'):
            self.execute()
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('duplicate launch')), self.assertRaisesRegex(
                execution.InvalidExecutorResult, 'missing or invalid'):
            self.execute('new-trigger')
        run = runtime.list_runs(self.sa.snapshot(), 't')[0]
        self.assertEqual(run['status'], 'running')
        self.assertEqual(len(task_io.pending(self.sa, 't')['messages']), 1)

    def test_ambiguous_launch_is_never_relaunched_from_another_clone(self):
        self.setup_tasks(); self.send()
        original = lifecycle.execute

        def interrupted(*args):
            result = original(*args)
            raise TaskError('Simulated controller interruption')

        with patch.object(lifecycle, 'execute', side_effect=interrupted):
            with self.assertRaisesRegex(TaskError, 'interruption'):
                self.execute()
        result = self.execute(store=self.sb)
        self.assertEqual(result['reason'], 'execution_outcome_unknown')
        self.assertEqual(len(runtime.list_runs(self.sa.snapshot(), 't')), 1)
        # The original controller can read its exited marker and finish without
        # restarting the worker or repeating its external operations.
        result = self.execute()
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')

    def test_original_execute_resumes_before_spawn_after_git_recovers(self):
        self.setup_tasks(); self.send()
        original = self.sa.transact

        def lose_launch_readback(operation_id, request, apply, **kwargs):
            receipt = original(operation_id, request, apply, **kwargs)
            if request['kind'] == 'run-execution':
                raise TaskError('Execution claim readback unavailable')
            return receipt

        with patch.object(self.sa, 'transact', side_effect=lose_launch_readback):
            with self.assertRaisesRegex(TaskError, 'claim readback unavailable'):
                self.execute()
        run = runtime.list_runs(self.sa.snapshot(), 't')[0]
        self.assertEqual(run['status'], 'running')
        self.assertEqual(self.execute(store=self.sb)['reason'], 'execution_outcome_unknown')
        self.assertEqual(self.execute()['steps'], [dict(task_id='t', run_id=run['run_id'], outcome='succeeded')])
        finished = runtime.list_runs(self.sa.snapshot(), 't')
        self.assertEqual([row['run_id'] for row in finished], [run['run_id']])
        self.assertEqual(finished[0]['execution_claim'], run['execution_claim'])

    def test_finish_failure_retries_after_worker_success_without_relaunch(self):
        self.setup_tasks(); self.send()
        original = runtime.publish

        def fail(*args, **kwargs):
            if kwargs.get('outcome'):
                raise GitFailure('Simulated save failure', {'definite_rejection': True})
            return original(*args, **kwargs)

        with patch.object(runtime, 'publish', side_effect=fail):
            with self.assertRaises(GitFailure):
                self.execute()
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('Worker relaunched')):
            result = self.execute()
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')

    def test_arrival_between_empty_check_and_slot_release_is_visible_after_finish(self):
        self.setup_tasks(); self.send()
        original = runtime.publish

        def arrive(*args, **kwargs):
            if kwargs.get('outcome'):
                self.send(mid='late')
            return original(*args, **kwargs)

        with patch.object(runtime, 'publish', side_effect=arrive):
            result = self.execute()
        self.assertEqual(result['pending_tasks'], ['t'])
        self.assertEqual([m['id'] for m in task_io.pending(self.sb, 't')['messages']], ['late'])

    def test_independent_callers_cannot_launch_the_same_task_twice(self):
        self.setup_tasks(); self.send()
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda pair: self.execute(pair[0], store=pair[1]),
                                    [('caller-a', self.sa), ('caller-b', self.sb)]))
        self.assertEqual(sum(len(r['steps']) for r in results), 1)
        self.assertEqual(len(runtime.list_runs(self.sa.snapshot(), 't')), 1)

    def test_executor_path_and_single_task_scope_are_caller_owned(self):
        self.setup_tasks()
        with self.assertRaisesRegex(TaskError, 'exactly one task'):
            self.execute(tasks=['t', 'other'])
        with self.assertRaisesRegex(TaskError, 'installed executable'):
            execution.execute(self.sa, 'bad', ['t'], 'worker', 'relative-command')
        with self.assertRaises(TaskError):
            execution.plan(self.sa, ['t', 't'])
        with self.assertRaises(TypeError):
            self.execute(continue_tasks=True)

    def test_completion_contract_is_bound_at_admission_and_verified_at_finish(self):
        self.setup_tasks(); self.send()
        result = self.execute(completion_contracts={'t': {'required': ['git'], 'context': {'input': 'synthetic'}}})
        run = runtime.load_run(self.sb.snapshot(), 't', result['steps'][0]['run_id'])[2]
        self.assertEqual(run['completion']['status'], 'succeeded')
        self.assertEqual(run['completion_contract']['required'], ['git'])
        with self.assertRaises(TaskError):
            self.execute('other', completion_contracts={'outside': {'required': ['git']}})

    def test_late_arrival_waits_for_a_separate_caller_invocation(self):
        self.setup_tasks(); self.send()
        original = runtime.publish
        arrivals = []

        def arrive(*args, **kwargs):
            if kwargs.get('outcome') and not arrivals:
                arrivals.append(self.send(mid='late'))
            return original(*args, **kwargs)

        with patch.object(runtime, 'publish', side_effect=arrive):
            result = self.execute()
        self.assertEqual([s['task_id'] for s in result['steps']], ['t'])
        self.assertEqual(result['pending_tasks'], ['t'])
        self.execute('next')
        self.assertEqual(task_io.pending(self.sb, 't')['messages'], [])

    def test_cli_has_one_entry_for_check_execute_and_interface_updates(self):
        def invoke(*args):
            result = self.command(sys.executable, str(fixtures.ROOT / 'bin/task-inbox'),
                                  '--repo', str(self.b), *args)
            return json.loads(result.stdout), fixtures.cli_json_lines(result.stderr)

        interface = self.base / 'interface.json'; interface.write_text(json.dumps(declaration()))
        invoke('--operation-id', 'cli-add', 'task', 'add', '--id', 't', '--title', 'Task',
               '--interface-file', str(interface))
        signals.enable(self.sa, 'signals'); self.send()
        before = self.sa.fetch()
        checked, diagnostics = invoke('execute', '--task', 't', '--check')
        self.assertEqual(diagnostics, [])
        self.assertEqual(checked['commit'], before)
        self.assertTrue(checked['decisions'][0]['ready'])
        executed, diagnostics = invoke('--operation-id', 'cli-invocation', 'execute', '--task', 't',
                                       '--runner', 'cli', '--executor', str(self.worker))
        self.assertEqual(executed['steps'][0]['outcome'], 'succeeded')
        self.assertEqual(diagnostics[0]['operation_id'], 'cli-invocation')
        edited, _ = invoke('--operation-id', 'cli-edit', 'task', 'edit', '--id', 't',
                           '--expected-revision', '1', '--interface-file', str(interface))
        self.assertEqual(edited['revision'], 2)

    def test_saved_finish_with_lost_reply_returns_the_recorded_outcome_without_relaunch(self):
        self.setup_tasks(); self.send()
        original = runtime.publish

        def lost_reply(*args, **kwargs):
            result = original(*args, **kwargs)
            if kwargs.get('outcome'):
                raise TaskError('Simulated lost finish response')
            return result

        with patch.object(runtime, 'publish', side_effect=lost_reply):
            first = self.execute()
        with patch.object(lifecycle, 'execute', side_effect=AssertionError('Worker relaunched')):
            result = self.execute(store=self.sb)
        self.assertEqual(first['steps'], result['steps'])
        self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
        self.assertEqual(task_io.pending(self.sb, 't')['messages'], [])

    def test_admission_reports_an_invalid_concurrent_result_as_an_error(self):
        self.setup_tasks()
        self.send()
        broken = self.base / 'missing-result-worker'
        broken.write_text('#!' + sys.executable + '\npass\n')
        broken.chmod(0o700)
        start = runtime.start

        def race(store, operation, task, runner, **kwargs):
            if runner == 'worker':
                with self.assertRaises(execution.InvalidExecutorResult):
                    execution.execute(store, 'competing', [task], 'other-runner', str(broken))
            return start(store, operation, task, runner, **kwargs)

        with patch.object(runtime, 'start', side_effect=race):
            with self.assertRaisesRegex(execution.InvalidExecutorResult, 'missing or invalid'):
                self.execute('selected')
        run, = runtime.list_runs(self.sb.snapshot(), 't')
        self.assertEqual((run['status'], run['runner_id']), ('running', 'other-runner'))
        self.assertEqual(len(task_io.pending(self.sb, 't')['messages']), 1)

    def test_admission_rechecks_inbox_after_another_worker_consumed_selected_inputs(self):
        self.setup_tasks(); self.send()
        original = runtime.start
        arrivals = []

        def competing_worker(*args, **kwargs):
            if kwargs.get('admission_check') and not arrivals:
                arrivals.append(True)
                original(self.sb, 'competitor', 't', 'other', run_id='other')
                self.prepare(run='other', store=self.sb)
                task_io.complete(self.sb, 'competing-ack', 't', 'other', 'one', {'status': 'succeeded'})
                runtime.publish(self.sb, 'competing-finish', 't', 'other', outcome='succeeded')
            return original(*args, **kwargs)

        with patch.object(runtime, 'start', side_effect=competing_worker):
            result = self.execute()
        self.assertEqual(result['reason'], 'inbox_empty')
        self.assertEqual(result['steps'], [])
        self.assertEqual(len(runtime.list_runs(self.sa.snapshot(), 't')), 1)

    def test_signal_selectors_plan_current_state_once_with_multiple_notice_revisions(self):
        self.setup_tasks('a', 't')
        runtime.edit_task(self.sa, 'selectors', 't', 1,
                          interface=declaration(reads=[{'type': 'report', 'task_id': 'a'}]))
        signals.subscribe(self.sa, 'subscribe', 'a', 't')
        self.start('source', task='a'); self.prepare('source', task='a')
        value = dict(schema_version=1, task_id='a', id='one', type='report', status='active', revision=1)
        signals.put(self.sa, 'a', 'source', value)
        signals.put(self.sa, 'a', 'source', dict(value, id='other', type='unsupported'))
        runtime.publish(self.sa, 'first', 'a', 'source')
        signals.put(self.sa, 'a', 'source', dict(value, revision=2, status='resolved', resolution='verified'))
        runtime.publish(self.sa, 'second', 'a', 'source', outcome='succeeded')
        plan = execution.plan(self.sb, ['t'])
        row = plan['decisions'][0]
        self.assertEqual(len(row['message_ids']), 2)
        self.assertEqual(len(row['ignored_message_ids']), 1)
        self.assertEqual([(r['id'], r['revision'], r['status']) for r in row['signals']], [('one', 2, 'resolved')])
        self.assertEqual(row['signals'][0]['commit'], plan['commit'])
        self.assertEqual(len(task_io.pending(self.sa, 't')['messages']), 3)

    def test_a_notice_ahead_of_fixed_main_never_admits(self):
        self.setup_tasks('a', 't')
        runtime.edit_task(self.sa, 'selectors', 't', 1,
                          interface=declaration(reads=[{'type': 'report'}]))
        mid = signals.message_id('a', 'missing', 99)
        task_io.send(self.sa, 'ahead', 't', mid, signals.KIND,
                     dict(schema_version=1, task_id='a', signal_id='missing', revision=99))
        with self.assertRaisesRegex(TaskError, 'ahead'):
            self.execute()
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 't'), [])

    def test_readiness_does_not_detect_execution_host(self):
        self.setup_tasks(); self.send()
        expected = execution.plan(self.sa, ['t'])
        for values in ({'GITHUB_ACTIONS': 'true'}, {'CODEX_CLOUD': '1'}, {'CODEX_LOCAL': '1'}):
            with patch.dict(os.environ, values):
                self.assertEqual(execution.plan(self.sa, ['t']), expected)

    def test_failed_terminal_result_stops_continuation(self):
        self.setup_tasks('a', 'b'); self.send('a'); self.send('b')
        self.script('import json,sys\nfrom pathlib import Path\nc=json.loads(Path(sys.argv[1]).read_text())\n'
                    'r={k:c["run"][k] for k in ("task_id","run_id","generation")}\n'
                    'r.update(protocol=c["protocol"],outcome="failed",summary="Verified failure")\n'
                    'Path(c["result_path"]).write_text(json.dumps(r))\n')
        result = self.execute(tasks=['a'])
        self.assertTrue(result['needs_attention'])
        self.assertEqual(result['steps'][0]['outcome'], 'failed')
        self.assertEqual(runtime.list_runs(self.sa.snapshot(), 'b'), [])

    def test_result_generation_is_an_integer_bound_to_the_admitted_run(self):
        run = dict(task_id='t', run_id='r', generation=1)
        path = self.base / 'result.json'
        result = dict(run, protocol=execution.PROTOCOL, outcome='succeeded', summary='Verified')
        for bad in (True, 2, '1', None):
            atomic_json(path, dict(result, generation=bad))
            with self.assertRaisesRegex(TaskError, 'bind'):
                execution.worker_result(path, run)
        atomic_json(path, result)
        self.assertEqual(execution.worker_result(path, run), result)

    def test_configured_lease_recovery_is_reused_without_reaping_on_old_intent_replay(self):
        for name, mode in [('task_lease_adapter.py', leases.MODE), ('task_timeout_adapter.py', leases.GENERATION)]:
            with self.subTest(mode=mode):
                case = shared.LeaseCase()
                case.adapter = fixtures.ROOT / 'test/fixtures' / name
                case.mode = mode
                case.setUp(); self.addCleanup(case.doCleanups)
                c = case.c
                runtime.edit_task(c.sa, 'interface', 't', 1, interface=declaration())
                signals.enable(c.sa, 'signals')
                leases.configure(c.sa, 'lease', 't', 2, mode=mode, profile='test', drained=True)
                c.start('expired')
                task_io.send(c.sa, 'input', 't', 'one', 'work', {})
                case.settings(now_ms=1300001)
                result = execution.execute(c.sb, 'lease-invocation', ['t'], 'worker', str(self.worker))
                self.assertEqual(result['steps'][0]['outcome'], 'succeeded')
                self.assertEqual(runtime.load_run(c.sa.snapshot(), 't', 'expired')[2]['status'], 'lost')
                c.start('replacement')
                before = runtime.load_run(c.sa.snapshot(), 't', 'replacement')[2]
                case.settings(now_ms=1700002)
                execution.execute(c.sa, 'lease-invocation', ['t'], 'worker', str(self.worker))
                self.assertEqual(runtime.load_run(c.sa.snapshot(), 't', 'replacement')[2], before)


if __name__ == '__main__':
    unittest.main()
