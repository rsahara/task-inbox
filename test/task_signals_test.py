"""Real Git coverage for current-state signals and inbox-only reconciliation."""
import json
from pathlib import Path
from unittest.mock import patch
from task_runtime_test import RuntimeCase
from task_runtime import runtime, signals, task_io
from task_runtime.store import TaskError, encode


def value(revision=1, **changes):
    return dict(dict(schema_version=1, task_id='source', id='check', revision=revision,
                     type='observation', status='active', payload={'detail': 'Observed'}), **changes)


class SignalTest(RuntimeCase):
    def setUp(self):
        super().setUp()
        signals.enable(self.sa, 'enable')
        for task in ('source', 'assessor', 'viewer'):
            self.add(task)
        signals.subscribe(self.sa, 'sub', 'source', 'assessor')
        signals.subscribe(self.sa, 'sub2', 'source', 'viewer')

    def prepared(self):
        self.start('run', task='source')
        return self.prepare('run', task='source')

    def publish(self, revision=1, **changes):
        signals.put(self.sa, 'source', 'run', value(revision, **changes))
        return runtime.publish(self.sa, 'publish-' + str(revision), 'source', 'run')

    def test_latest_state_batch_and_revision_identity(self):
        self.prepared()
        self.publish()
        self.publish(2, type='opportunity')
        messages = task_io.pending(self.sb, 'assessor')['messages']
        self.assertEqual(len(messages), 2)
        self.assertEqual({m['id'] for m in messages}, {signals.message_id('source','check',r) for r in (1,2)})
        for m in messages:
            self.assertEqual(signals.read_notice(self.sb, m)['type'], 'opportunity')
        self.assertEqual(signals.sync(self.sb)['delivered'], 0)
        self.start('consume', task='assessor')
        for i,m in enumerate(messages):
            task_io.complete(self.sa, 'ack-'+str(i), 'assessor', 'consume', m['id'], {'status':'succeeded'})
        self.assertFalse(task_io.pending(self.sb, 'assessor')['messages'])
        self.assertEqual(signals.sync(self.sb)['delivered'], 0)

    def test_missing_legacy_delivery_snapshot_defers_the_notice_after_publication(self):
        from task_runtime.store import GitFailure
        self.prepared()
        signals.put(self.sa, 'source', 'run', value())
        push, snapshot = self.sa.push, self.sa.snapshot
        published = False
        def write(*args, **kwargs):
            nonlocal published
            result = push(*args, **kwargs)
            if args[0] == self.sa.ref:
                published = True
            return result
        def read():
            if published:
                raise GitFailure('unavailable', {'definite_rejection': False})
            return snapshot()
        with patch.object(self.sa, 'push', side_effect=write), patch.object(self.sa, 'snapshot', side_effect=read):
            saved = runtime.publish(self.sa, 'save', 'source', 'run')
        self.assertTrue(saved['notifications']['pending'])
        self.assertTrue(saved['notifications']['needs_attention'])
        self.assertEqual(saved['authority_commit'], self.sb.fetch())
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'], [])
        self.assertEqual(signals.sync(self.sb)['delivered'], 2)

    def test_old_main_defers_legacy_notices_until_the_next_publication(self):
        self.prepared()
        signals.put(self.sa, 'source', 'run', value())
        push = self.sa.push
        def delay_main(ref, *args, **options):
            if ref != self.sa.ref:
                return push(ref, *args, **options)
        with patch.object(self.sa, 'push', side_effect=delay_main):
            saved = runtime.publish(self.sa, 'save', 'source', 'run')
        self.assertTrue(saved['committed'])
        self.assertTrue(saved['notifications']['pending'])
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'], [])
        replay = runtime.publish(self.sa, 'save', 'source', 'run')
        self.assertEqual(replay['authority_commit'], saved['authority_commit'])
        self.assertEqual(replay['notifications']['delivered'], 2)

    def test_legacy_notices_reuse_the_confirmed_main_for_each_subscriber(self):
        self.prepared()
        signals.put(self.sa, 'source', 'run', value())
        push, snapshot = self.sa.push, self.sa.snapshot
        published = False
        reads = 0
        def write(*args, **kwargs):
            nonlocal published
            result = push(*args, **kwargs)
            if args[0] == self.sa.ref:
                published = True
            return result
        def read():
            nonlocal reads
            if published:
                reads += 1
            return snapshot()
        with patch.object(self.sa, 'push', side_effect=write), patch.object(self.sa, 'snapshot', side_effect=read):
            saved = runtime.publish(self.sa, 'save', 'source', 'run')
        self.assertEqual(saved['notifications']['delivered'], 2)
        self.assertEqual(reads, 1)

    def test_publication_replay_delivers_a_late_first_subscription_from_its_current_snapshot(self):
        self.add('late-source')
        self.start('run', task='late-source')
        self.prepare('run', task='late-source')
        signals.put(self.sa, 'late-source', 'run', value(task_id='late-source'))
        from task_runtime.store import CONTROL, git
        operation = self.sa.new_id()
        receipt = ':(literal)' + CONTROL + '/operations/' + operation + '.json'
        with patch('task_runtime.store.git', wraps=git) as calls:
            first = runtime.publish(self.sa, operation, 'late-source', 'run')
        self.assertFalse(first['notifications']['required'])
        self.assertFalse(any('--full-history' in call.args and receipt in call.args for call in calls.call_args_list))
        signals.subscribe(self.sb, 'late-route', 'late-source', 'viewer')
        with patch.object(self.sa, 'snapshot', wraps=self.sa.snapshot) as reads:
            replay = runtime.publish(self.sa, operation, 'late-source', 'run')
        self.assertEqual(reads.call_count, 1)
        self.assertEqual(replay['authority_commit'], first['authority_commit'])
        self.assertEqual(replay['notifications']['delivered'], 1)
        message, = task_io.pending(self.sb, 'viewer')['messages']
        self.assertEqual(message['payload']['task_id'], 'late-source')

    def test_replay_delivers_from_the_snapshot_that_first_observes_its_receipt(self):
        self.add('late-source')
        self.start('run', task='late-source')
        self.prepare('run', task='late-source')
        signals.put(self.sa, 'late-source', 'run', value(task_id='late-source'))
        send = self.sa.push
        delayed = []
        def delay_main(ref, candidate, expected, **options):
            if ref == self.sa.ref:
                delayed.append((ref, candidate, expected))
                return
            return send(ref, candidate, expected, **options)
        with patch.object(self.sa, 'push', side_effect=delay_main):
            first = runtime.publish(self.sa, 'save', 'late-source', 'run')
        self.assertEqual(len(delayed), 1)
        transact = self.sa.transact
        def accept_before_receipt_lookup(*args, **options):
            send(*delayed.pop())
            signals.subscribe(self.sb, 'subscribe-late', 'late-source', 'viewer')
            return transact(*args, **options)
        with patch.object(self.sa, 'transact', side_effect=accept_before_receipt_lookup), patch.object(
                self.sa, 'snapshot', wraps=self.sa.snapshot) as reads:
            replay = runtime.publish(self.sa, 'save', 'late-source', 'run')
        self.assertEqual(reads.call_count, 1)
        self.assertEqual(replay['authority_commit'], first['authority_commit'])
        self.assertEqual(replay['notifications']['delivered'], 1)
        message, = task_io.pending(self.sb, 'viewer')['messages']
        self.assertEqual(message['payload']['task_id'], 'late-source')

    def test_legacy_inbox_read_failure_after_one_delivery_can_resume(self):
        from task_runtime.store import GitFailure
        self.prepared()
        original = task_io.IOStore.optional
        def read(stream, *args, **kwargs):
            if stream.manifest['task_id'] == 'viewer':
                raise GitFailure('inbox read unavailable', {'definite_rejection': False})
            return original(stream, *args, **kwargs)
        with patch.object(task_io.IOStore, 'optional', new=read):
            saved = self.publish()
        self.assertTrue(saved['notifications']['pending'])
        self.assertIsNone(saved['notifications']['delivered'])
        self.assertEqual(len(task_io.pending(self.sb, 'assessor')['messages']), 1)
        self.assertEqual(task_io.pending(self.sb, 'viewer')['messages'], [])
        self.assertEqual(signals.sync(self.sb)['delivered'], 1)

    def test_partial_delivery_and_lost_response_recover_elsewhere(self):
        self.prepared()
        original = task_io.send
        def interrupted(store, op, task, *args, **kwargs):
            result = original(store, op, task, *args, **kwargs)
            if task == 'assessor':
                raise TaskError('lost response')
            return result
        with patch.object(task_io, 'send', side_effect=interrupted):
            with self.assertRaisesRegex(TaskError, 'lost response'):
                self.publish()
        self.assertEqual(len(task_io.pending(self.sb,'assessor')['messages']),1)
        self.assertFalse(task_io.pending(self.sb,'viewer')['messages'])
        self.assertEqual(signals.sync(self.sb)['delivered'],1)
        self.assertEqual(signals.sync(self.sb)['delivered'],0)
        self.assertFalse(any('outbox' in p or 'signal-heads' in p for p in self.sb.snapshot().entries))

    def test_intermediate_revisions_need_not_be_delivered(self):
        self.prepared()
        with patch.object(task_io,'send',side_effect=TaskError('offline')):
            for revision in (1,2):
                with self.assertRaisesRegex(TaskError,'offline'):
                    self.publish(revision)
        signals.sync(self.sb)
        self.assertEqual([m['payload']['revision'] for m in task_io.pending(self.sb,'viewer')['messages']], [2])

    def test_start_recovers_unfinished_sync(self):
        self.prepared()
        with patch.object(task_io,'send',side_effect=TaskError('offline')):
            with self.assertRaises(TaskError):
                self.publish()
        self.start('consumer',task='viewer',store=self.sb)
        self.assertEqual(len(task_io.pending(self.sb,'viewer')['messages']),1)

    def test_wake_recovers_saved_signal_before_empty_inbox_check(self):
        self.prepared()
        with patch.object(task_io, 'send', side_effect=TaskError('offline')):
            with self.assertRaises(TaskError):
                self.publish()
        self.assertFalse(task_io.pending(self.sb, 'viewer')['messages'])
        result = task_io.wake(self.sb, 'wake-viewer', 'viewer', 'worker', 'consumer')
        self.assertEqual(result['action'], 'start')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)
        self.assertEqual(task_io.wake(self.sb, 'wake-viewer', 'viewer', 'worker', 'consumer')['run']['run_id'], 'consumer')
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)

    def test_put_after_interrupted_prepare_preserves_retry(self):
        self.start('run', task='source')
        original = runtime.git
        def interrupted(repo, *args, **kwargs):
            if args[:2] == ('worktree', 'add'):
                raise OSError('interrupted prepare')
            return original(repo, *args, **kwargs)
        with patch.object(runtime, 'git', side_effect=interrupted):
            with self.assertRaisesRegex(OSError, 'interrupted prepare'):
                self.prepare('run', task='source')
        local = json.loads(runtime.local_state(self.sa, 'source', 'run').read_text())
        self.assertFalse(local['prepared'])
        with self.assertRaisesRegex(TaskError, 'Prepare the run'):
            signals.put(self.sa, 'source', 'run', value())
        self.assertFalse(Path(local['path']).exists())
        self.prepare('run', task='source')
        self.publish()
        self.assertEqual(len(task_io.pending(self.sb, 'viewer')['messages']), 1)

    def test_put_rejects_workspace_replaced_by_an_ordinary_directory(self):
        work = self.prepared()
        (work / '.git').unlink()
        with self.assertRaises((TaskError, RuntimeError)):
            signals.put(self.sa, 'source', 'run', value())
        self.assertFalse((work / 'tasks/source/data/signals/check.json').exists())

    def test_list_before_subscription_and_late_subscription(self):
        self.add('late')
        self.prepared(); self.publish()
        self.assertEqual(signals.catalog(self.sb.snapshot(),'source')['check']['value'],value())
        self.assertFalse(task_io.pending(self.sb,'late')['messages'])
        signals.subscribe(self.sb,'late-sub','source','late')
        signals.sync(self.sb)
        self.assertEqual(len(task_io.pending(self.sb,'late')['messages']),1)

    def test_ended_records_retained_and_hidden_by_default(self):
        work=self.prepared(); self.publish()
        self.publish(2,status='resolved',resolution='Verified')
        self.assertFalse(signals.catalog(self.sb.snapshot(),'source',include_ended=False))
        self.assertEqual(signals.catalog(self.sb.snapshot(),'source')['check']['value']['status'],'resolved')
        (work/'tasks/source/data/signals/check.json').unlink()
        with self.assertRaisesRegex(TaskError,'physical deletion'):
            runtime.publish(self.sa,'delete','source','run')
        cli=Path(__file__).resolve().parents[1]/'bin/task-inbox'
        result=self.command('python3',str(cli),'--repo',str(self.b),'signal','list','--task','source')
        self.assertEqual(json.loads(result.stdout),{'signals':{}})

    def test_conflict_reported_without_stopping_sibling_delivery(self):
        self.prepared()
        mid=signals.message_id('source','check',1)
        task_io.send(self.sa,'collision','assessor',mid,'manual',{})
        with self.assertRaisesRegex(TaskError,'different content'):
            self.publish()
        self.assertEqual(len(task_io.pending(self.sb,'viewer')['messages']),1)
        self.assertTrue(signals.sync(self.sb)['needs_attention'])

    def test_collision_allows_unrelated_admission_and_owned_revision_repair(self):
        import contextlib
        import io
        self.add('unrelated')
        self.prepared()
        mid = signals.message_id('source', 'check', 1)
        task_io.send(self.sa, 'collision', 'assessor', mid, 'manual', {})
        signals.put(self.sa, 'source', 'run', value())
        with self.assertRaisesRegex(TaskError, 'different content'):
            runtime.publish(self.sa, 'finish-collision', 'source', 'run', outcome='succeeded')
        with contextlib.redirect_stderr(io.StringIO()) as diagnostics:
            self.start('unrelated-run', task='unrelated', store=self.sb)
        self.assertNotIn('signal-sync-blocked', diagnostics.getvalue())
        with contextlib.redirect_stderr(io.StringIO()) as diagnostics:
            self.start('repair', task='source', store=self.sb)
            result = task_io.wake(self.sb, 'consume-collision', 'assessor', 'consumer', 'consume')
        self.assertEqual(result['action'], 'start')
        self.assertIn('signal-sync-blocked', diagnostics.getvalue())
        self.prepare('repair', task='source', store=self.sb)
        signals.put(self.sb, 'source', 'repair', value(2))
        runtime.publish(self.sb, 'save-repair', 'source', 'repair', outcome='succeeded')
        self.assertFalse(signals.sync(self.sb)['blocked'])
        self.assertEqual(task_io.message(self.sb, 'assessor', mid)[0]['kind'], 'manual')
        latest = signals.message_id('source', 'check', 2)
        self.assertEqual(task_io.message(self.sb, 'assessor', latest)[0]['payload']['revision'], 2)

    def test_ordinary_output_does_not_notify(self):
        work=self.prepared()
        self.output(work,'tasks/source/data/report.json',encode({'answer':42}))
        result=runtime.publish(self.sa,'ordinary','source','run',outcome='succeeded')
        self.assertFalse(result['notifications']['required'])
        self.assertFalse(task_io.pending(self.sb,'viewer')['messages'])

    def test_revision_ownership_and_multiple_types(self):
        self.prepared(); self.publish()
        with self.assertRaisesRegex(TaskError,'newer revision'):
            signals.put(self.sa,'source','run',value(type='changed'))
        with self.assertRaisesRegex(TaskError,'owner'):
            signals.put(self.sa,'source','run',value(task_id='other'))
        signals.put(self.sa,'source','run',value(id='second',type='opportunity'))
        runtime.publish(self.sa,'second','source','run',outcome='succeeded')
        self.assertEqual(len(signals.catalog(self.sb.snapshot(),'source')),2)


class EnableSignalsTest(RuntimeCase):
    def test_enable_requires_drained_runs(self):
        self.add('source'); self.start('old',task='source')
        with self.assertRaisesRegex(TaskError,'all runs'):
            signals.enable(self.sa,'busy')
        runtime.publish(self.sa,'finish','source','old',outcome='cancelled',discard_output=True)
        signals.enable(self.sa,'idle')
        self.assertEqual(self.sb.snapshot().json('.task-system/config.json')['schema_version'],10)


class IndexedSignalTest(RuntimeCase):
    init_options={'index':'registry/tasks.json','task_root':'units'}
    def test_configured_layout(self):
        signals.enable(self.sa,'enable')
        self.add('source',path='units/producer',data_path='outputs/producer')
        self.add('consumer',path='units/consumer')
        signals.subscribe(self.sa,'subscribe','source','consumer')
        self.start('r',task='source'); self.prepare('r',task='source')
        self.assertTrue(signals.put(self.sa,'source','r',value())['path'].startswith('outputs/producer/signals/'))
        runtime.publish(self.sa,'save','source','r',outcome='succeeded')
        self.assertEqual(len(task_io.pending(self.sb,'consumer')['messages']),1)
