"""Real Git regression tests for atomic main inbox and signal contracts."""
import json
import sys
from unittest.mock import patch

from task_runtime_test import ROOT, RuntimeCase
from task_runtime import interfaces, lifecycle, main_io, maintenance, runtime, signals, task_io
from task_runtime import store as storage
from task_runtime.store import GitFailure, TaskError, digest, encode, git


def interface(required=False):
    return dict(schema_version=2, inbox=['signal-changed', 'work'], readiness='inbox',
                signals=dict(reads=[], writes=[dict(id='data-a', type='example/data', required=required),
                                               dict(id='data-b', type='example/data')]))


def signal(sid='data-a', value=1):
    return dict(schema_version=1, task_id='source', id=sid, revision=1,
                type='example/data', status='active', value=dict(count=value))


class MainInboxTest(RuntimeCase):
    def setUp(self):
        super().setUp()
        for task in ('source', 'viewer', 'observer'):
            self.add(task, interface=interface())
        signals.enable(self.sa, 'signals')
        main_io.migrate(self.sa, 'migrate', drained=True)

    def run_source(self, rid, values):
        self.start(rid, task='source')
        work = self.prepare(rid, task='source')
        for value in values:
            signals.put(self.sa, 'source', rid, value)
        return work

    def finish(self, rid, **kwargs):
        return runtime.publish(self.sa, 'finish-' + rid, 'source', rid, outcome='succeeded', **kwargs)

    def test_pending_batches_messages_and_receipts_across_windows(self):
        snapshot = self.sa.snapshot()
        inbox = main_io.inbox(snapshot, 'viewer')
        accepted = task_io.INBOX_BATCH_SIZE
        changes = {}
        for index in range(accepted + 2):
            mid = f'input-{index:03}'
            message = dict(schema_version=1, id=mid, kind='work', payload={'index': index})
            changes[inbox + mid + '.json'] = encode(message)
            if index < accepted:
                receipt = task_io.receipt_path('viewer', mid, snapshot)
                changes[receipt] = encode(dict(schema_version=2, task_id='viewer', message_id=mid,
                    message_sha256=digest(message), run_id='finished', generation=1,
                    result={'status': 'succeeded'}))
        self.sa.transact('fixture-inbox', {'kind': 'fixture'}, lambda _snapshot: (changes, {}))
        authority = self.sb.snapshot()
        with patch.object(storage, 'git', wraps=storage.git) as commands:
            pending = task_io.pending(self.sb, 'viewer', authority=authority)
        self.assertEqual(pending['commit'], authority.commit)
        self.assertEqual([m['id'] for m in pending['messages']],
                         [f'input-{accepted:03}', f'input-{accepted + 1:03}'])
        batches = [call for call in commands.call_args_list if call.args[1:] == ('cat-file', '--batch')]
        self.assertEqual([len(call.kwargs['input'].splitlines()) for call in batches], [2 * accepted, 2])

    def test_inbox_batch_decodes_each_message_only_when_needed(self):
        task_io.send(self.sa, 'send-first', 'viewer', 'first', 'work', {})
        task_io.send(self.sa, 'send-second', 'viewer', 'second', 'work', {})
        snapshot = self.sa.snapshot()
        messages = task_io.inbox_messages(snapshot, main_io.inbox(snapshot, 'viewer'))

        with patch.object(task_io.json, 'loads', wraps=json.loads) as loads:
            self.assertEqual(next(messages)['id'], 'first')
            self.assertEqual(loads.call_count, 1)
            self.assertEqual(next(messages)['id'], 'second')
            self.assertEqual(loads.call_count, 2)

    def test_pending_falls_back_to_individual_reads_after_a_batch_timeout(self):
        task_io.send(self.sa, 'send-first', 'viewer', 'first', 'work', {})
        task_io.send(self.sa, 'send-second', 'viewer', 'second', 'work', {})
        snapshot = self.sa.snapshot()
        expired = GitFailure('Git cat-file timed out', dict(definite_rejection=False, timeout=True))

        def time_out_batch(repo, *args, **kwargs):
            if args == ('cat-file', '--batch'):
                raise expired
            return git(repo, *args, **kwargs)

        with patch.object(storage, 'git', side_effect=time_out_batch) as commands:
            pending = task_io.pending(self.sa, 'viewer', authority=snapshot)
        self.assertEqual([m['id'] for m in pending['messages']], ['first', 'second'])
        batch = next(call for call in commands.call_args_list if call.args[1:] == ('cat-file', '--batch'))
        single_reads = [call.args[3] for call in commands.call_args_list if call.args[1:3] == ('cat-file', 'blob')]
        self.assertTrue(set(batch.kwargs['input'].splitlines()).issubset(single_reads))

    def test_pending_rejects_a_missing_object_in_batch_response(self):
        task_io.send(self.sa, 'send', 'viewer', 'input', 'work', {})
        snapshot = self.sa.snapshot()

        def missing(repo, *args, **kwargs):
            if args == ('cat-file', '--batch'):
                return kwargs['input'].splitlines()[0].encode() + b' missing\n'
            return git(repo, *args, **kwargs)

        with patch.object(storage, 'git', side_effect=missing), \
                self.assertRaisesRegex(TaskError, 'did not return the requested metadata blob'):
            task_io.pending(self.sa, 'viewer', authority=snapshot)

    def test_finish_accepts_a_workspace_path_with_trailing_space(self):
        self.start('with-space', task='source')
        work = self.base / 'workspace '
        runtime.prepare(self.sa, 'source', 'with-space', work)
        artifact = 'tasks/source/data/report.txt'
        self.output(work, artifact, b'published')
        self.assertEqual(self.finish('with-space')['status'], 'succeeded')
        self.assertEqual(self.sb.snapshot().read(artifact), b'published')

    def test_output_merge_distinguishes_content_conflicts_from_git_failures(self):
        entries = [self.sa.blob(value) for value in (b'base\n', b'current\n', b'submitted\n')]
        path = 'tasks/source/data/report.txt'
        unavailable = GitFailure('Git merge-file timed out', dict(definite_rejection=False, exit_code=None))

        def fail_merge(repo, *args, **options):
            if args[0] == 'merge-file':
                raise unavailable
            return git(repo, *args, **options)

        with patch.object(main_io, 'git', side_effect=fail_merge), self.assertRaises(GitFailure) as failure:
            main_io.merge_entry(self.sa, path, *entries)
        self.assertIs(failure.exception, unavailable)
        with self.assertRaisesRegex(TaskError, 'Concurrent output content conflict'):
            main_io.merge_entry(self.sa, path, *entries)
        binary = [self.sa.blob(value) for value in (b'\0base', b'\0current', b'\0submitted')]
        with self.assertRaisesRegex(TaskError, 'Concurrent output content conflict'):
            main_io.merge_entry(self.sa, path, *binary)

    def test_unaccepted_publication_remains_replayable_after_another_preparation_and_gc(self):
        work = self.run_source('one', [])
        path = 'tasks/source/data/report.txt'
        self.output(work, path, b'original')
        with patch.object(self.sa, 'push', return_value=None):
            runtime.publish(self.sa, 'first', 'source', 'one')
        self.output(work, path, b'changed')
        with patch.object(self.sa, 'push', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            runtime.publish(self.sa, 'second', 'source', 'one')
        git(self.a, 'prune', '--expire=now')
        runtime.publish(self.sa, 'first', 'source', 'one')
        self.assertEqual(self.sb.snapshot().read(path), b'original')

    def test_replayed_finish_collects_the_run_and_preserves_a_different_local_snapshot(self):
        work = self.run_source('one', [])
        path = 'tasks/source/data/report.txt'
        self.output(work, path, b'original')
        with patch.object(self.sa, 'push', return_value=None):
            self.finish('one')
        self.output(work, path, b'unpublished')
        with patch.object(self.sa, 'push', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            runtime.publish(self.sa, 'other', 'source', 'one')
        self.output(work, path, b'original')
        git(self.a, 'prune', '--expire=now')
        self.finish('one')
        snapshot = self.sb.snapshot()
        self.assertEqual(snapshot.read(path), b'original')
        self.assertIsNone(runtime.load_task(snapshot, 'source')[1]['slots']['1']['run_id'])
        record = runtime.run_path('source', 'one', snapshot) + '/run.json'
        self.assertNotIn(record, snapshot.entries)
        self.assertFalse(work.exists())
        self.assertFalse(runtime.local_state(self.sa, 'source', 'one').exists())
        ref = 'refs/task-runtime-snapshots/' + self.sa.local.name + '/source/one'
        self.assertEqual(git(self.a, 'show', ref + ':' + path), 'unpublished')

    def test_forward_is_one_push_and_missing_update_leaves_the_source_retryable(self):
        task_io.send(self.sa, 'send', 'source', 'input', 'work', {})
        self.run_source('one', [])
        args = ('source', 'one', 'input', 'viewer', 'out', 'work', {'count': 1})
        with patch.object(self.sa, 'push', return_value=None) as dropped:
            task_io.forward(self.sa, 'first', *args)
        dropped.assert_called_once()
        self.assertEqual(task_io.status(self.sb, 'source', 'input')['status'], 'pending')
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'], [])
        self.finish('one')
        self.run_source('two', [])
        args = ('source', 'two', *args[2:])
        with patch.object(self.sa, 'push', wraps=self.sa.push) as pushed:
            completed = task_io.forward(self.sa, 'second', *args)
        pushed.assert_called_once()
        _, commit, parent = pushed.call_args.args
        from task_runtime.store import Snapshot
        for tree, present in [(Snapshot(self.sb, self.sb.fetch()), True), (Snapshot(self.sa, parent), False)]:
            self.assertIs(bool(tree.json(main_io.inbox(tree, 'viewer') + 'out.json')), present)
            self.assertIs(bool(tree.json(task_io.receipt_path('source', 'input', tree))), present)
        self.assertEqual(self.sb.fetch(), commit)
        self.assertEqual(completed['result'], dict(status='succeeded', destination_task='viewer', message_id='out'))
        self.start('consumer', task='viewer')
        task_io.complete(self.sb, 'consume', 'viewer', 'consumer', 'out', {'status': 'succeeded'})
        self.finish('two')
        self.assertEqual(task_io.forward(self.sb, 'second', *args), completed)
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'], [])
        with self.assertRaisesRegex(TaskError, 'another request'):
            task_io.forward(self.sb, 'second', *args[:-1], {'changed': True})

    def test_forward_refuses_to_consume_the_source_on_concurrent_destination_conflict(self):
        task_io.send(self.sa, 'source-input', 'source', 'input', 'work', {})
        self.start('one', task='source')
        push = self.sa.push
        def race(ref, candidate, expected):
            task_io.send(self.sb, 'concurrent', 'viewer', 'out', 'work', {'different': True})
            return push(ref, candidate, expected)
        with patch.object(self.sa, 'push', side_effect=race), self.assertRaises(task_io.MessageConflict):
            task_io.forward(self.sa, 'transfer', 'source', 'one', 'input', 'viewer', 'out', 'work', {'different': 1})
        self.assertEqual(task_io.status(self.sb, 'source', 'input')['status'], 'pending')
        self.assertIs(task_io.message(self.sb, 'viewer', 'out')[0]['payload']['different'], True)

    def test_forward_cannot_create_a_delivery_for_an_already_completed_source(self):
        task_io.send(self.sa, 'send', 'source', 'input', 'work', {})
        self.start('one', task='source')
        result = dict(status='succeeded', destination_task='viewer', message_id='out')
        task_io.complete(self.sa, 'ack', 'source', 'one', 'input', result)
        args = (self.sa, 'transfer', 'source', 'one', 'input', 'viewer', 'out', 'work', {})
        with self.assertRaisesRegex(TaskError, 'already completed'):
            task_io.forward(*args)
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        task_io.send(self.sa, 'existing', 'viewer', 'out', 'work', {})
        self.assertEqual(task_io.forward(*args)['result'], result)

    def test_separate_input_acknowledgement_stays_pending_until_accepted(self):
        task_io.send(self.sa, 'send', 'source', 'input', 'work', {})
        self.run_source('one', [])
        args = (self.sa, 'ack', 'source', 'one', 'input', {'status': 'succeeded'})
        with patch.object(self.sa, 'push', return_value=None), self.assertRaisesRegex(TaskError, 'readback failed'):
            task_io.complete(*args)
        self.assertEqual(task_io.status(self.sb, 'source', 'input')['status'], 'pending')
        task_io.complete(*args)
        self.finish('one')
        self.assertEqual(task_io.status(self.sb, 'source', 'input')['status'], 'succeeded')

    def test_changed_and_per_run_delivery_exact_ids_and_atomic_finish(self):
        signals.subscribe(self.sa, 'sub-a', 'source', 'viewer', signal_id='data-a')
        signals.subscribe(self.sa, 'sub-b', 'source', 'observer', signal_id='data-b', on='run')
        self.run_source('one', [signal(), signal('data-b')])
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        self.finish('one')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)
        self.assertEqual(len(task_io.pending(self.sb, 'observer')['messages']), 1)
        self.finish('one')
        self.assertEqual(len(task_io.pending(self.sb, 'observer')['messages']), 1)
        self.run_source('two', [signal(), signal('data-b')])
        self.finish('two')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)
        notices = task_io.pending(self.sb, 'observer')['messages']
        self.assertEqual({n['payload']['run_id'] for n in notices}, {'one', 'two'})
        self.assertEqual({n['payload']['revision'] for n in notices}, {1})
        self.assertFalse(self.sa.remote_tip('refs/heads/task-io/viewer/inbox'))
        self.run_source('three', [signal(value=2)])
        self.finish('three')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 2)
        self.assertEqual(len(task_io.pending(self.sb, 'observer')['messages']), 2)
        # Each message addition shares its authority commit with terminal success.
        name = main_io.inbox(self.sa.snapshot(), 'viewer') + next(m['id'] for m in task_io.pending(self.sa, 'viewer')['messages'] if m['payload']['revision'] == 2) + '.json'
        commit = self.git(self.a, 'log', '-1', '--format=%H', self.sa.fetch(), '--', name)
        from task_runtime.store import Snapshot
        self.assertEqual(runtime.load_run(Snapshot(self.sa, commit), 'source', 'three')[2]['status'], 'succeeded')

    def test_latest_pending_changes_apply_to_existing_and_captured_notices(self):
        def revisions(task='viewer'):
            return sorted((m['payload']['signal_id'], m['payload']['revision'])
                          for m in task_io.pending(self.sb, task)['messages'])

        route = signals.subscribe(self.sa, 'sub-a', 'source', 'viewer', signal_id='data-a')
        signals.subscribe(self.sa, 'sub-b', 'source', 'viewer', signal_id='data-b')
        signals.subscribe(self.sa, 'sub-observer', 'source', 'observer', signal_id='data-a')
        self.run_source('one', [signal(), signal('data-b')])
        self.finish('one')
        self.run_source('two', [signal(value=2)])
        self.finish('two')
        old = next(m['id'] for m in task_io.pending(self.sb, 'viewer')['messages']
                   if m['payload']['signal_id'] == 'data-a' and m['payload']['revision'] == 1)
        latest = signals.subscribe(self.sa, 'enable-latest', 'source', 'viewer', signal_id='data-a', pending='latest')
        self.assertEqual(latest['id'], route['id'])
        self.assertEqual(latest['after_revision'], route['after_revision'])
        same = signals.subscribe(self.sa, 'resub', 'source', 'viewer', signal_id='data-a')
        self.assertEqual(same['pending'], 'latest')
        self.assertEqual(revisions(), [('data-a', 2), ('data-b', 1)])
        self.assertEqual(revisions('observer'), [('data-a', 1), ('data-a', 2)])
        with patch.object(signals, 'catalog', wraps=signals.catalog) as catalog:
            self.assertEqual(signals.sync(self.sb, task_id='source')['delivered'], 0)
            self.assertEqual(catalog.call_count, 1)
        status = task_io.status(self.sb, 'viewer', old)
        self.assertEqual(status['status'], 'superseded')
        self.assertIsNone(status['receipt'])

        self.start('consume', task='viewer')
        self.prepare('consume', task='viewer')
        captured = {m['id']: {'status': 'succeeded'} for m in task_io.pending(self.sb, 'viewer')['messages']}
        main_io.stage_results(self.sa, 'viewer', 'consume', captured)
        self.run_source('three', [signal(value=3)])
        self.finish('three')
        runtime.publish(self.sa, 'finish-consume', 'viewer', 'consume', outcome='succeeded')
        self.assertEqual(revisions(), [('data-a', 3)])
        for mid in captured:
            self.assertEqual(task_io.status(self.sb, 'viewer', mid)['status'], 'succeeded')
        self.start('consume-latest', task='viewer')
        self.prepare('consume-latest', task='viewer')
        message = task_io.pending(self.sb, 'viewer')['messages'][0]
        runtime.publish(self.sa, 'finish-latest', 'viewer', 'consume-latest', outcome='succeeded',
                        input_results={message['id']: {'status': 'succeeded'}})
        self.assertEqual(signals.sync(self.sa)['delivered'], 0)
        self.assertEqual(revisions(), [])
        signals.subscribe(self.sa, 'use-all', 'source', 'viewer', signal_id='data-a', pending='all')
        self.assertEqual(revisions(), [])
        self.assertEqual(task_io.status(self.sb, 'viewer', old)['status'], 'superseded')

    def test_latest_uses_delivered_not_published_revision_before_sync(self):
        from task_runtime import cli
        args = cli.parser().parse_args(['signal', 'subscribe', '--task', 'source', '--consumer', 'viewer',
                                        '--signal-id', 'data-a', '--pending', 'latest'])
        self.assertEqual(args.pending, 'latest')
        signals.subscribe(self.sa, 'latest', 'source', 'viewer', signal_id='data-a', pending=args.pending)
        for rev in (1, 2):
            self.run_source('r' + str(rev), [signal(value=rev)])
            self.finish('r' + str(rev))
        # Simulate a retained source revision still awaiting sync.
        path = signals.catalog(self.sa.snapshot(), 'source')['data-a']['path']
        self.sa.transact('advance', {'kind': 'fixture'}, lambda snapshot:
                         ({path: encode(dict(signal(value=3), revision=3))}, {}))
        self.assertEqual([m['payload']['revision'] for m in task_io.pending(self.sb, 'viewer')['messages']], [2])
        self.assertEqual(signals.sync(self.sa)['delivered'], 1)
        self.assertEqual([m['payload']['revision'] for m in task_io.pending(self.sb, 'viewer')['messages']], [3])
        self.assertEqual(signals.sync(self.sa)['delivered'], 0)

    def test_latest_requires_exact_change_subscription(self):
        for options in ({}, {'signal_id': 'data-a', 'on': 'run'}):
            with self.assertRaisesRegex(TaskError, 'signal-level change'):
                signals.subscribe(self.sa, 'invalid', 'source', 'viewer', pending='latest', **options)

    def test_input_result_output_and_notification_commit_or_none(self):
        signals.subscribe(self.sa, 'sub', 'source', 'viewer', signal_id='data-a')
        task_io.send(self.sa, 'request', 'source', 'input', 'work', {})
        self.run_source('one', [signal()])
        before = self.sa.fetch()
        with self.assertRaises(TaskError):
            self.finish('one', input_results={'missing': {'status': 'succeeded'}})
        self.assertEqual(before, self.sa.fetch())
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        # The failed operation binds its input body; use a new explicit finish operation.
        runtime.publish(self.sa, 'finish-correct', 'source', 'one', outcome='succeeded',
                        input_results={'input': {'status': 'succeeded'}})
        self.assertFalse(task_io.pending(self.sb, 'source')['messages'])
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)

    def test_staged_input_results_remain_pending_until_successful_finish(self):
        task_io.send(self.sa, 'request', 'source', 'input', 'work', {})
        self.run_source('one', [])
        before = self.sa.fetch()
        main_io.stage_results(self.sa, 'source', 'one', {'input': {'status': 'succeeded'}})
        self.assertEqual(self.sa.fetch(), before)
        self.assertTrue(task_io.pending(self.sb, 'source')['messages'])
        runtime.publish(self.sa, 'save', 'source', 'one')
        self.assertTrue(task_io.pending(self.sb, 'source')['messages'])
        self.finish('one')
        self.assertFalse(task_io.pending(self.sb, 'source')['messages'])
        self.assertEqual(self.finish('one')['status'], 'succeeded')

    def test_common_supervisor_allows_verified_finish_and_rejects_changed_command_before_spawn(self):
        definition = runtime.load_task(self.sa.snapshot(), 'source')[0]
        definition['execution']['heartbeat_seconds'] = 1
        self.sa.transact('fast-heartbeat', dict(kind='fixture'),
                         lambda snapshot: ({'tasks/source/task.json': encode(definition)}, {}))
        self.run_source('one', [])
        child = self.base / 'finishing-worker.py'
        done = self.base / 'worker-exited'
        child.write_text('import sys,time\nfrom pathlib import Path\n'
            + 'sys.path.insert(0, ' + repr(str(ROOT / 'foundation')) + ')\n'
            + 'from task_runtime import runtime\nfrom task_runtime.store import Store\n'
            + 'runtime.publish(Store(' + repr(str(self.a)) + '), "child-finish", "source", "one", outcome="succeeded")\n'
            + 'time.sleep(1.5)\nPath(' + repr(str(done)) + ').touch()\n')
        result = lifecycle.execute(self.sa, 'source', 'one', [sys.executable, str(child)], worker_finish=True)
        self.assertEqual(result['exit_code'], 0)
        self.assertTrue(done.exists())
        self.run_source('two', [])
        with patch.object(runtime, 'heartbeat', side_effect=TaskError('ownership lost')):
            with self.assertRaisesRegex(TaskError, 'ownership lost'):
                lifecycle.execute(self.sa, 'source', 'two', [sys.executable, '-c', 'raise AssertionError("launched")'], worker_finish=True)
        with self.assertRaisesRegex(TaskError, 'same run and command'):
            lifecycle.execute(self.sa, 'source', 'two', [sys.executable, '-c', 'raise AssertionError("relaunched")'], worker_finish=True)

    def test_heartbeat_and_finish_do_not_commit_worker_files_or_merge_history(self):
        work = self.run_source('one', [])
        self.output(work, 'tasks/source/data/report.txt')
        head = self.git(work, 'rev-parse', 'HEAD')
        staged = self.git(work, 'diff', '--cached')
        runtime.heartbeat(self.sa, 'source', 'one')
        self.assertEqual(head, self.git(work, 'rev-parse', 'HEAD'))
        self.assertEqual(staged, self.git(work, 'diff', '--cached'))
        self.finish('one')
        self.assertEqual(self.sa.snapshot().read('tasks/source/data/report.txt'), b'output\n')
        self.assertFalse(self.git(self.a, 'rev-list', '--merges', self.sa.fetch()))
        self.assertFalse(self.sa.remote_tip('refs/heads/task-runtime/source/one/work'))

    def test_discard_after_publication_does_not_require_an_implicit_remote_checkpoint(self):
        work = self.run_source('one', [])
        self.output(work, 'tasks/source/data/accepted.txt')
        runtime.publish(self.sa, 'publish', 'source', 'one')
        self.output(work, 'tasks/source/data/unadopted.txt')
        runtime.publish(self.sa, 'cancel', 'source', 'one', outcome='cancelled', discard_output=True)
        snap = self.sa.snapshot()
        self.assertEqual(runtime.load_run(snap, 'source', 'one')[2]['status'], 'cancelled')
        self.assertIsNotNone(snap.read('tasks/source/data/accepted.txt'))
        self.assertIsNone(snap.read('tasks/source/data/unadopted.txt'))
        self.assertTrue((work / 'tasks/source/data/unadopted.txt').exists())

    def test_another_clone_can_discard_after_publish_without_the_local_snapshot(self):
        task_io.send(self.sa, 'request-discard', 'source', 'input', 'work', {})
        work = self.run_source('remote-discard', [])
        accepted = 'tasks/source/data/accepted.txt'
        unadopted = 'tasks/source/data/unadopted.txt'
        self.output(work, accepted, b'accepted\n')
        main_io.stage_results(self.sa, 'source', 'remote-discard', {'input': dict(status='succeeded')})
        published = runtime.publish(self.sa, 'publish-discard', 'source', 'remote-discard')
        self.output(work, accepted, b'not adopted\n')
        self.output(work, unadopted)
        self.sb.snapshot()
        self.assertNotEqual(self.command('git', '-C', str(self.b), 'cat-file', '-e',
                                         published['source_head'] + '^{commit}', ok=False).returncode, 0)
        result = runtime.publish(self.sb, 'remote-cancel', 'source', 'remote-discard',
                                 outcome='cancelled', discard_output=True)
        snap = self.sa.snapshot()
        self.assertEqual(result['status'], 'cancelled')
        self.assertIsNone(runtime.load_task(snap, 'source')[1]['slots']['1']['run_id'])
        self.assertEqual(snap.read(accepted), b'accepted\n')
        self.assertIsNone(snap.read(unadopted))
        self.assertEqual((work / accepted).read_bytes(), b'not adopted\n')
        self.assertTrue((work / unadopted).exists())
        self.assertEqual([m['id'] for m in task_io.pending(self.sa, 'source')['messages']], ['input'])
        self.assertTrue(git(self.b, 'cat-file', '-e', result['source_head'] + '^{commit}', predicate=True))
        self.assertEqual(runtime.publish(self.sa, 'remote-cancel', 'source', 'remote-discard',
                                        outcome='cancelled', discard_output=True)['source_head'], result['source_head'])

    def test_restore_explicit_checkpoint_after_publish_keeps_raw_merge_baseline(self):
        name = 'tasks/source/data/shared.txt'
        self.sa.transact('seed-restore', dict(kind='fixture'), lambda s: ({name: b'a\nb\nc\nd\ne\n'}, {}))
        work = self.run_source('restored', [])
        run = runtime.check(self.sa, 'source', 'restored')
        self.output(work, name, b'a\nb\nc\nd\nworker\n')
        self.git(work, 'add', '.'); self.git(work, 'commit', '-m', 'Explicit output')
        self.sa.transact('concurrent-restore', dict(kind='fixture'), lambda s: ({name: b'main\nb\nc\nd\ne\n'}, {}))
        published = runtime.publish(self.sa, 'before-restore', 'source', 'restored')
        self.output(work, name, b'a\nb\nlater\nd\nworker\n')
        self.output(work, 'tasks/source/data/unpublished.txt', b'checkpoint only\n')
        self.git(work, 'add', '.'); self.git(work, 'commit', '-m', 'Explicit later checkpoint')
        self.git(work, 'push', 'origin', 'HEAD:' + run['work_ref'])
        restored = self.base / 'restored-other-clone'
        runtime.prepare(self.sb, 'source', 'restored', restored, restore=True, stopped=True, settled=True)
        self.assertNotEqual(self.command('git', '-C', str(self.b), 'cat-file', '-e',
                                         published['source_head'] + '^{commit}', ok=False).returncode, 0)
        runtime.publish(self.sb, 'finish-restored', 'source', 'restored', outcome='succeeded')
        self.assertEqual(self.sa.snapshot().read(name), b'main\nb\nlater\nd\nworker\n')
        self.assertEqual(self.sa.snapshot().read('tasks/source/data/unpublished.txt'), b'checkpoint only\n')

    def test_restore_accepts_a_boundary_checked_merge_checkpoint(self):
        work = self.run_source('merge-restore', [])
        run = runtime.check(self.sa, 'source', 'merge-restore')
        base = self.git(work, 'rev-parse', 'HEAD')
        other = self.git(work, 'commit-tree', base + '^{tree}', '-p', base, '-m', 'Other branch')
        self.git(work, 'commit', '--allow-empty', '-m', 'Worker branch')
        head = self.git(work, 'rev-parse', 'HEAD')
        self.output(work, 'tasks/source/data/merge-only.txt')
        self.git(work, 'add', '.')
        merged = self.git(work, 'commit-tree', self.git(work, 'write-tree'), '-p', head, '-p', other, '-m', 'Merge')
        self.git(work, 'reset', '--hard', merged)
        runtime.publish(self.sa, 'save-merge-restore', 'source', 'merge-restore')
        self.git(work, 'push', 'origin', 'HEAD:' + run['work_ref'])
        runtime.prepare(self.sb, 'source', 'merge-restore', self.base / 'restored-merge',
                        restore=True, stopped=True, settled=True)
        runtime.publish(self.sb, 'finish-merge-restore', 'source', 'merge-restore', outcome='succeeded')
        self.assertEqual(self.sa.snapshot().read('tasks/source/data/merge-only.txt'), b'output\n')

    def test_restore_rejects_a_corrupted_published_source_baseline(self):
        work = self.run_source('damaged-source', [])
        run = runtime.check(self.sa, 'source', 'damaged-source')
        name = 'tasks/source/data/output.txt'
        self.output(work, name)
        self.git(work, 'add', '.'); self.git(work, 'commit', '-m', 'Explicit checkpoint')
        runtime.publish(self.sa, 'save-damaged', 'source', 'damaged-source')
        self.git(work, 'push', 'origin', 'HEAD:' + run['work_ref'])
        self.sa.transact('damage-source', dict(kind='fixture'), lambda s: ({
            'tasks/source/runs/damaged-source/source/' + name: b'corrupted\n'}, {}))
        with self.assertRaisesRegex(TaskError, 'source baseline differs'):
            runtime.prepare(self.sb, 'source', 'damaged-source', self.base / 'damaged-restore',
                            restore=True, stopped=True, settled=True)
        self.assertEqual(runtime.check(self.sa, 'source', 'damaged-source')['status'], 'running')

    def test_output_declarations_use_publishable_identity_bounds(self):
        for invalid in ('data.a', 'a' * 97, 'data.*', 'a' * 97 + '*'):
            contract = interface('*' not in invalid)
            contract['signals']['writes'][0]['id'] = invalid
            with self.subTest(identity=invalid), self.assertRaises(TaskError):
                interfaces.validate(contract)
        maximum = 'a' * 96
        contract = interface(True)
        contract['signals']['writes'][0]['id'] = maximum
        runtime.edit_task(self.sa, 'max-output', 'source', 1, interface=contract)
        self.run_source('max-output', [signal(maximum)])
        self.finish('max-output')
        self.assertIn(maximum, signals.catalog(self.sa.snapshot(), 'source'))

    def test_history_with_preexisting_files_is_retained_locally_without_upload(self):
        self.start('protected-history', task='source')
        run = runtime.check(self.sa, 'source', 'protected-history')
        work = self.base / 'protected-workspace'
        self.git(self.a, 'worktree', 'add', '--detach', str(work), run['definition_commit'])
        self.output(work, 'unrelated.txt', b'preserved synthetic note\n')
        self.git(work, 'add', 'unrelated.txt')
        runtime.prepare(self.sa, 'source', 'protected-history', work, mode='workspace')
        self.output(work, 'tasks/source/data/output.txt')
        self.git(work, 'add', 'tasks/source/data/output.txt')
        self.git(work, 'commit', '-m', 'Explicit mixed checkpoint')
        head = self.git(work, 'rev-parse', 'HEAD')
        self.finish('protected-history')
        ref = 'refs/tags/task-work-history/source/protected-history'
        self.assertEqual(self.git(self.a, 'rev-parse', ref), head)
        self.assertIsNone(self.sa.remote_tip(ref))
        self.assertIsNone(self.sa.snapshot().read('unrelated.txt'))
        self.assertEqual(self.sa.snapshot().read('tasks/source/data/output.txt'), b'output\n')
        self.assertEqual((work / 'unrelated.txt').read_bytes(), b'preserved synthetic note\n')

    def test_finish_captures_restored_and_deleted_published_files(self):
        name = 'tasks/source/data/existing.txt'
        new = 'tasks/source/data/new.txt'
        self.sa.transact('seed', dict(kind='fixture'), lambda s: ({name: b'original\n'}, {}))
        work = self.run_source('reverted', [])
        self.output(work, name, b'intermediate\n')
        self.output(work, new)
        runtime.publish(self.sa, 'intermediate', 'source', 'reverted')
        self.output(work, name, b'original\n')
        (work / new).unlink()
        self.assertFalse(self.git(work, 'status', '--porcelain'))
        self.finish('reverted')
        self.assertEqual(self.sb.snapshot().read(name), b'original\n')
        self.assertIsNone(self.sb.snapshot().read(new))
        self.assertFalse(work.exists())

    def test_cleanup_preserves_explicit_commit_history_in_remote_tag(self):
        work = self.run_source('committed', [])
        self.output(work, 'tasks/source/data/output.txt')
        self.git(work, 'add', '.')
        self.git(work, 'commit', '-m', 'Explicit output history')
        self.git(work, 'commit', '--allow-empty', '-m', 'Explicit empty checkpoint')
        head = self.git(work, 'rev-parse', 'HEAD')
        self.finish('committed')
        self.assertFalse(work.exists())
        ref = 'refs/tags/task-work-history/source/committed'
        self.assertEqual(self.sa.remote_tip(ref), head)
        self.git(self.b, 'fetch', 'origin', ref)
        self.assertEqual(self.git(self.b, 'rev-parse', 'FETCH_HEAD'), head)
        self.assertEqual(self.git(self.b, 'log', '-2', '--format=%s', head).splitlines(),
                         ['Explicit empty checkpoint', 'Explicit output history'])
        self.assertFalse(self.git(self.a, 'rev-list', '--merges', self.sa.fetch()))

    def test_finish_captures_files_created_only_in_an_explicit_merge_commit(self):
        work = self.run_source('merged', [])
        base = self.git(work, 'rev-parse', 'HEAD')
        other = self.git(work, 'commit-tree', base + '^{tree}', '-p', base, '-m', 'Other branch')
        self.git(work, 'commit', '--allow-empty', '-m', 'Worker branch')
        head = self.git(work, 'rev-parse', 'HEAD')
        name = 'tasks/source/data/merge-only.txt'
        self.output(work, name, b'merge output\n')
        self.git(work, 'add', name)
        tree = self.git(work, 'write-tree')
        merged = self.git(work, 'commit-tree', tree, '-p', head, '-p', other, '-m', 'Merge resolution')
        self.git(work, 'reset', '--hard', merged)
        self.assertFalse(self.git(work, 'status', '--porcelain'))
        self.finish('merged')
        self.assertEqual(self.sa.snapshot().read(name), b'merge output\n')
        self.assertFalse(work.exists())
        self.assertEqual(self.sa.remote_tip('refs/tags/task-work-history/source/merged'), merged)

    def test_finish_manifest_includes_authority_events_with_and_without_heartbeat(self):
        for heartbeat in (False, True):
            rid = 'events-' + str(heartbeat).lower()
            work = self.run_source(rid, [])
            if heartbeat:
                runtime.heartbeat(self.sa, 'source', rid)
            task_io.emit(self.sa, 'emit-' + rid, 'source', rid, 'intent', 'external-intent', {})
            with patch.object(maintenance, 'maintain'):
                self.finish(rid)
            run = runtime.load_run(self.sa.snapshot(), 'source', rid)[2]
            saved = task_io.IOStore(self.sa, 'source', run).optional()
            self.assertEqual(saved.json('events/intent.json')['id'], 'intent')
            self.assertEqual(maintenance.collect(self.sa, 'source', rid, apply=True)['status'], 'done')
            self.assertFalse(work.exists())

    def test_live_io_reader_combines_authority_events_and_isolated_heartbeat(self):
        self.run_source('live-events', [])
        run = runtime.check(self.sa, 'source', 'live-events')
        self.assertIsNone(task_io.IOStore(self.sb, 'source', run).optional().commit)
        task_io.emit(self.sa, 'intent-live', 'source', 'live-events', 'intent', 'external-intent', {})
        view = task_io.IOStore(self.sb, 'source', run).optional()
        self.assertEqual(view.json('events/intent.json')['kind'], 'external-intent')
        self.assertIsNone(view.json('state.json'))
        runtime.heartbeat(self.sa, 'source', 'live-events')
        view = task_io.IOStore(self.sb, 'source', run).optional()
        self.assertEqual(view.json('events/intent.json')['kind'], 'external-intent')
        self.assertEqual(view.json('state.json')['run_id'], 'live-events')

    def test_run_io_transaction_rechecks_main_events_after_a_cas_conflict(self):
        self.run_source('decision', [])
        run = runtime.check(self.sa, 'source', 'decision')
        stream = task_io.IOStore(self.sa, 'source', run)
        stream.ensure()
        push = self.sa.push
        raced = []
        def competing_push(ref, candidate, expected, **kwargs):
            if ref == self.sa.ref and not raced:
                raced.append(True)
                task_io.emit(self.sb, 'external', 'source', 'decision', 'external', 'external-intent', {})
            return push(ref, candidate, expected, **kwargs)
        def decide(snapshot):
            if snapshot.json('events/external.json'):
                raise TaskError('External effects require reconciliation')
            return {'events/failure.json': encode(dict(kind='failure'))}, {}
        with patch.object(self.sa, 'push', side_effect=competing_push):
            with self.assertRaisesRegex(TaskError, 'External effects'):
                stream.transact('decide-failure', dict(kind='fixture-decision'), decide)
        self.assertIsNone(self.sa.snapshot().read('tasks/source/runs/decision/io/events/failure.json'))
        self.assertEqual(runtime.check(self.sa, 'source', 'decision')['status'], 'running')

    def test_required_output_and_type_contract(self):
        runtime.edit_task(self.sa, 'required', 'source', 1, interface=interface(True))
        self.run_source('one', [])
        with self.assertRaisesRegex(TaskError, 'Required output'):
            self.finish('one')
        with self.assertRaisesRegex(TaskError, 'declared output'):
            signals.put(self.sa, 'source', 'one', signal('undeclared'))

    def test_main_events_complete_and_lost_finish_reply(self):
        task_io.send(self.sa, 'request', 'source', 'input', 'work', {})
        self.run_source('one', [signal()])
        task_io.emit(self.sa, 'intent', 'source', 'one', 'intent', 'external-intent', {'operation': 'example'})
        self.assertIsNotNone(self.sa.snapshot().read('tasks/source/runs/one/io/events/intent.json'))
        task_io.complete(self.sa, 'complete', 'source', 'one', 'input', {'status': 'succeeded'})
        self.assertFalse(task_io.pending(self.sb, 'source')['messages'])
        original = self.sa.push
        lost = [False]
        def push(ref, candidate, expected, **kwargs):
            result = original(ref, candidate, expected, **kwargs)
            if ref == self.sa.ref and not lost[0]:
                lost[0] = True
                raise GitFailure('simulated lost response', {'definite_rejection': False})
            return result
        with patch.object(self.sa, 'push', side_effect=push):
            self.finish('one')
        self.assertEqual(self.finish('one')['status'], 'succeeded')

    def test_intermediate_publication_preserves_pending_signal_until_finish(self):
        signals.subscribe(self.sa, 'sub', 'source', 'viewer', signal_id='data-a')
        work = self.run_source('one', [signal()])
        self.output(work, 'tasks/source/data/report.txt')
        head = self.git(work, 'rev-parse', 'HEAD')
        runtime.publish(self.sa, 'checkpoint', 'source', 'one')
        self.assertEqual(self.git(work, 'rev-parse', 'HEAD'), head)
        self.assertEqual(signals.catalog(self.sa.snapshot(), 'source'), {})
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        signals.put(self.sa, 'source', 'one', signal(value=2))
        self.finish('one')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'][0]['payload']['signal']['value'], dict(count=2))

    def test_initial_policy_subscription_identity_and_failed_runs(self):
        self.run_source('one', [signal()]); self.finish('one')
        route = signals.subscribe(self.sa, 'next', 'source', 'viewer', signal_id='data-a')
        signals.subscribe(self.sa, 'current', 'source', 'observer', signal_id='data-a', initial='current')
        signals.sync(self.sa)
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        self.assertEqual(len(task_io.pending(self.sb, 'observer')['messages']), 1)
        with self.assertRaisesRegex(TaskError, 'another request'):
            signals.subscribe(self.sa, 'next', 'source', 'viewer', signal_id='data-a', on='run')
        self.run_source('failed', [signal(value=2)])
        runtime.publish(self.sa, 'fail', 'source', 'failed', outcome='failed')
        self.assertEqual(signals.catalog(self.sa.snapshot(), 'source')['data-a']['value']['revision'], 1)
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        self.run_source('two', [signal(value=2)]); self.finish('two')
        same = signals.subscribe(self.sa, 'same', 'source', 'viewer', signal_id='data-a')
        self.assertEqual(route['after_revision'], same['after_revision'])
        first = next(m for m in task_io.pending(self.sb, 'observer')['messages'] if m['payload']['revision'] == 1)
        frozen = signals.read_notice(self.sb, first)['signal']
        self.assertEqual(frozen, signal())
        self.assertNotIn('path', signals.read_notice(self.sb, first))

    def test_concurrent_main_change_uses_normal_content_merge_and_conflicts_retain_run(self):
        name = 'tasks/source/data/shared.txt'
        self.sa.transact('seed-file', dict(kind='fixture'), lambda s: ({name: b'a\nb\nc\n'}, {}))
        work = self.run_source('one', [])
        self.output(work, name, b'a\nb\nworker\n')
        self.sa.transact('other-writer', dict(kind='fixture'), lambda s: ({name: b'main\nb\nc\n'}, {}))
        self.finish('one')
        self.assertEqual(self.sb.snapshot().read(name), b'main\nb\nworker\n')
        work = self.run_source('two', [])
        self.output(work, name, b'conflicting worker\n')
        self.sa.transact('other-conflict', dict(kind='fixture'), lambda s: ({name: b'conflicting main\n'}, {}))
        before = self.sa.fetch()
        with self.assertRaisesRegex(TaskError, 'content conflict'):
            self.finish('two')
        self.assertEqual(self.sa.fetch(), before)
        self.assertEqual(runtime.check(self.sa, 'source', 'two')['status'], 'running')

    def test_schema_validation_and_notification_conflict_prevent_finish(self):
        contract = interface()
        contract['signals']['writes'][0]['value_schema'] = 'schemas/data.json'
        runtime.edit_task(self.sa, 'schema', 'source', 1, interface=contract)
        self.sa.transact('schema-file', dict(kind='fixture'), lambda s: ({
            'tasks/source/schemas/data.json': encode(dict(type='object', required=['count'],
                properties=dict(count=dict(type='integer')), additionalProperties=False))}, {}))
        self.run_source('one', [])
        with self.assertRaisesRegex(TaskError, 'declared type'):
            signals.put(self.sa, 'source', 'one', dict(signal(), value=dict(count='invalid')))
        signals.put(self.sa, 'source', 'one', signal())
        route = signals.subscribe(self.sa, 'sub', 'source', 'viewer', signal_id='data-a')
        mid = signals.notice_id(dict(task_id='source', signal_id='data-a', subscription_id=route['id'],
                                    trigger='change', revision=1))
        task_io.send(self.sa, 'collision', 'viewer', mid, 'work', {})
        before = self.sa.fetch()
        with self.assertRaisesRegex(TaskError, 'different content'):
            self.finish('one')
        self.assertEqual(self.sa.fetch(), before)
        self.assertEqual(signals.catalog(self.sb.snapshot(), 'source'), {})

    def test_packaged_cli_validates_declared_values_and_delivers_at_finish(self):
        declared = interface()
        declared['signals']['writes'][0]['value_schema'] = 'schemas/value.json'
        runtime.edit_task(self.sa, 'declare-schema', 'source', 1, interface=declared)
        self.sa.transact('schema-file', dict(kind='fixture'), lambda s: ({
            'tasks/source/schemas/value.json': encode(dict(type='object', required=['count']))}, {}))
        signals.subscribe(self.sa, 'sub', 'source', 'viewer', signal_id='data-a')
        self.run_source('one', [])
        package = self.base / 'task-inbox.pyz'
        self.command(sys.executable, str(ROOT / 'bin/build-task-inbox'), '--output', str(package))
        value = self.base / 'signal.json'; value.write_bytes(encode(signal()))
        common = (sys.executable, str(package), '--repo', str(self.a))
        self.command(*common, 'signal', 'put', '--task', 'source', '--run-id', 'one', '--file', str(value))
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        self.command(*common, '--operation-id', 'packaged-finish', 'run', 'finish', '--task', 'source',
                     '--run-id', 'one', '--outcome', 'succeeded')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)


    def test_executor_owned_dirty_files_and_index_survive_finish(self):
        self.start('one', task='source')
        run = runtime.check(self.sa, 'source', 'one')
        work = self.base / 'executor-workspace'
        self.git(self.a, 'worktree', 'add', '--detach', str(work), run['definition_commit'])
        self.output(work, 'unrelated.txt', b'preserve me\n')
        self.git(work, 'add', 'unrelated.txt')
        self.output(work, 'another.txt', b'untracked\n')
        runtime.prepare(self.sa, 'source', 'one', work, mode='workspace')
        self.output(work, 'tasks/source/data/output.txt', b'accepted\n')
        self.git(work, 'add', 'tasks/source/data/output.txt')
        self.git(work, 'commit', '-m', 'Explicit task commit', '--only', '--', 'tasks/source/data/output.txt')
        self.output(work, 'tasks/source/data/later.txt', b'kept dirty until finish\n')
        head = self.git(work, 'rev-parse', 'HEAD')
        index = self.git(work, 'diff', '--cached')
        self.finish('one')
        self.assertEqual(self.git(work, 'rev-parse', 'HEAD'), head)
        self.assertEqual(self.git(work, 'diff', '--cached'), index)
        self.assertEqual((work / 'unrelated.txt').read_bytes(), b'preserve me\n')
        self.assertEqual((work / 'another.txt').read_bytes(), b'untracked\n')
        self.assertIsNone(self.sb.snapshot().read('unrelated.txt'))
        self.assertEqual(self.sb.snapshot().read('tasks/source/data/output.txt'), b'accepted\n')



class InboxMigrationTest(RuntimeCase):
    def test_legacy_publication_without_subscribers_completes_on_push(self):
        self.add('source', interface=interface())
        signals.enable(self.sa, 'enable-signals')
        self.start('old', task='source')
        self.prepare('old', task='source')
        signals.put(self.sa, 'source', 'old', signal())
        pushed = False
        push, snapshot = self.sa.push, self.sa.snapshot
        def deliver(*args, **kwargs):
            nonlocal pushed
            value = push(*args, **kwargs)
            if args[0] == self.sa.ref:
                pushed = True
            return value
        def read():
            if pushed:
                raise TaskError('main read after successful push')
            return snapshot()
        for operation, outcome in [('save', None), ('end', 'succeeded')]:
            pushed = False
            with patch.object(self.sa, 'push', side_effect=deliver), patch.object(self.sa, 'snapshot', side_effect=read):
                result = runtime.publish(self.sa, operation, 'source', 'old', outcome=outcome)
            self.assertTrue(pushed)
            self.assertFalse(result['notifications']['required'])
        self.assertEqual(runtime.load_run(self.sb.snapshot(), 'source', 'old')[2]['status'], 'succeeded')

    def test_replaying_legacy_finish_after_migration_does_not_emit_new_notifications(self):
        self.add('source', interface=interface())
        self.add('viewer', interface=interface())
        signals.enable(self.sa, 'enable-signals')
        self.start('old', task='source')
        self.prepare('old', task='source')
        signals.put(self.sa, 'source', 'old', signal())
        runtime.publish(self.sa, 'finish-old', 'source', 'old', outcome='succeeded')
        main_io.migrate(self.sa, 'migrate', drained=True)
        signals.subscribe(self.sa, 'sub', 'source', 'viewer', signal_id='data-a', initial='current')
        before = self.sb.fetch()
        runtime.publish(self.sa, 'finish-old', 'source', 'old', outcome='succeeded')
        self.assertEqual(self.sb.fetch(), before)

    def test_existing_messages_receipts_and_busy_fence(self):
        self.add()
        task_io.send(self.sa, 'request', 't', 'one', 'work', {})
        self.start('old')
        with self.assertRaises(TaskError):
            main_io.migrate(self.sa, 'blocked', drained=True)
        runtime.publish(self.sa, 'cancel', 't', 'old', outcome='cancelled', discard_output=True)
        main_io.migrate(self.sa, 'migrate', drained=True)
        self.assertEqual([m['id'] for m in task_io.pending(self.sb, 't')['messages']], ['one'])
        self.assertTrue(main_io.enabled(self.sa.snapshot()))
        with self.assertRaises(TaskError):
            main_io.migrate(self.sa, 'no-confirmation')

    def test_cutover_installs_exact_routes_in_same_commit(self):
        self.add('a', interface=interface()); self.add('b', interface=interface())
        result = main_io.migrate(self.sa, 'cutover', drained=True, subscriptions=[
            dict(task_id='a', consumer='b', signal_id='data-a', on='run')])
        snap = self.sa.snapshot()
        self.assertTrue(main_io.enabled(snap))
        self.assertEqual(snap.json(signals.SUBSCRIPTIONS)['subscriptions'][0]['on'], 'run')
        self.assertEqual(main_io.migrate(self.sb, 'cutover', drained=True, subscriptions=[
            dict(task_id='a', consumer='b', signal_id='data-a', on='run')])['operation_id'], result['operation_id'])
