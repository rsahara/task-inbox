"""Storage invariants, local durability, and transactions against real Git objects."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from task_runtime_test import RuntimeCase
from task_runtime import git_support, layout, maintenance, runtime
from task_runtime.store import (CONTROL, GitFailure, Snapshot, Store, TaskError,
                                atomic_json, digest, encode, git, identity, local_lock,
                                refs_overlap, safe_path)


class StorageValidationTest(unittest.TestCase):
    def test_tracking_refspec_matches_are_literal_outside_one_wildcard(self):
        for value, pattern, expected in [
                ('refs/heads/main', 'refs/heads/main', ''),
                ('refs/heads/other', 'refs/heads/main', None),
                ('refs/cache/a/work', 'refs/cache/*/work', 'a'),
                ('refs/cache/a/work', 'refs/cache/*', 'a/work'),
                ('refs/cache/a/state', 'refs/cache/*/work', None),
                ('refs/other/a/work', 'refs/cache/*/work', None),
                ('abc', 'ab*bc', None), ('anything', '*/*', None)]:
            with self.subTest(value=value, pattern=pattern):
                self.assertEqual(maintenance.ref_match(value, pattern), expected)

    def test_identifiers_and_paths_enforce_portable_boundaries(self):
        for value in ('a', '0', 'a_b-c', 'x' * 96):
            self.assertEqual(identity(value), value)
        for value in (None, 1, '', 'A', '-a', 'a.b', 'a/b', 'a\n', 'x' * 97):
            with self.subTest(identifier=value), self.assertRaises(TaskError):
                identity(value)
        for value in ('tasks/a', 'space name/file', '日本語/結果', 'literal/[a]*'):
            self.assertEqual(safe_path(value), value)
        for value in ('', './a', '../a', 'a/../b', '/a', 'a//b', 'a/',
                      '.git/config', 'a/.git/b', 'a\\b', 'a\nb', 'a\x00b'):
            with self.subTest(path=value), self.assertRaises(TaskError):
                safe_path(value)
        self.assertTrue(refs_overlap('a', 'a/b'))
        self.assertTrue(refs_overlap('a/b', 'a'))
        self.assertTrue(refs_overlap('a', 'a'))
        self.assertFalse(refs_overlap('a', 'ab'))

    def test_encoding_and_digest_are_order_independent_and_preserve_unicode(self):
        value = {'z': '日本語', 'a': [1, True, None]}
        self.assertEqual(encode(value), encode(dict(reversed(list(value.items())))))
        self.assertTrue(encode(value).endswith(b'\n'))
        self.assertIn('日本語'.encode(), encode(value))
        self.assertEqual(json.loads(encode(value)), value)
        self.assertEqual(digest(value), digest(json.loads(encode(value))))
        self.assertNotEqual(digest(value), digest(dict(value, z='changed')))

    def test_atomic_write_failure_preserves_previous_value_and_removes_temporary_file(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'nested/state.json'
            atomic_json(path, {'version': 1})
            with patch('task_runtime.store.os.replace', side_effect=OSError('fixture failure')):
                with self.assertRaises(OSError):
                    atomic_json(path, {'version': 2})
            self.assertEqual(json.loads(path.read_text()), {'version': 1})
            self.assertEqual(list(path.parent.iterdir()), [path])
            atomic_json(path, {'version': 3})
            self.assertEqual(json.loads(path.read_text()), {'version': 3})

    def test_lock_timeout_and_exception_release(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'operation.lock'
            with local_lock(path):
                with self.assertRaisesRegex(TaskError, 'busy'):
                    with local_lock(path, timeout=0):
                        self.fail('exclusive lock was acquired twice')
            with self.assertRaisesRegex(RuntimeError, 'fixture'):
                with local_lock(path):
                    raise RuntimeError('fixture')
            with local_lock(path, timeout=0):
                pass
            with local_lock(path, shared=True), local_lock(path, shared=True):
                with self.assertRaises(TaskError):
                    with local_lock(path, timeout=0):
                        self.fail('exclusive lock ignored shared readers')


class StoreTest(RuntimeCase):
    def snapshot_with(self, changes):
        parent = self.sa.fetch()
        return Snapshot(self.sa, self.sa.commit(parent, changes, 'fixture snapshot'))

    def test_snapshot_defaults_binary_content_and_regular_file_requirement(self):
        data = b'\x00\xff\r\n'
        blob = self.sa.blob(data)
        snapshot = self.snapshot_with({'binary': data, 'executable': ('100755', 'blob', blob[2]),
                                       'link': ('120000', 'blob', self.sa.blob(b'binary')[2])})
        self.assertEqual(snapshot.read('binary'), data)
        self.assertEqual(snapshot.read('executable'), data)
        self.assertEqual(snapshot.read('missing', b'fallback'), b'fallback')
        self.assertEqual(snapshot.json('missing', {'default': True}), {'default': True})
        with self.assertRaisesRegex(TaskError, 'regular file'):
            snapshot.read('link')
        empty = Snapshot(self.sa, None)
        self.assertEqual(empty.entries, {})
        self.assertEqual(empty.content_hash('binary'), digest({}))
        self.assertNotEqual(snapshot.content_hash('binary'), empty.content_hash('binary'))

    def test_tree_rejects_collisions_without_discarding_existing_files(self):
        first = self.sa.commit(None, {'dir/one': b'one', 'dir/two': b'two', 'file': b'file'}, 'fixture')
        for changes, error in [({'new': b'file', 'new/child': b'child'}, 'collision'),
                               ({'dir': b'replacement', 'dir/one': None}, 'undeleted files'),
                               ({'file/child': b'child'}, 'not a directory')]:
            with self.subTest(changes=list(changes)), self.assertRaisesRegex(TaskError, error):
                self.sa.commit(first, changes, 'invalid')
        replaced = self.sa.commit(first, {'dir': b'replacement', 'dir/one': None, 'dir/two': None}, 'replace')
        snapshot = Snapshot(self.sa, replaced)
        self.assertEqual(snapshot.read('dir'), b'replacement')
        self.assertNotIn('dir/one', snapshot.entries)
        deleted = self.sa.commit(first, {'dir/one': None, 'dir/two': None, 'missing/child': None}, 'delete')
        self.assertEqual(set(Snapshot(self.sa, deleted).entries), {'file'})
        self.assertEqual(Snapshot(self.sa, first).read('dir/two'), b'two')

    def test_commit_uses_private_ref_without_staging_checkout_or_hooks(self):
        head = self.git(self.a, 'rev-parse', 'HEAD')
        refs = self.git(self.a, 'for-each-ref', '--format=%(refname) %(objectname)')
        worktrees = self.git(self.a, 'worktree', 'list', '--porcelain')
        (self.a / 'staged.txt').write_bytes(b'staged\n')
        self.git(self.a, 'add', 'staged.txt')
        index = (self.a / '.git/index').read_bytes()
        alternate = self.base / 'alternate-index'
        alternate.write_bytes(index)
        hooks = self.a / '.git/hooks'
        hooks.mkdir(exist_ok=True)
        self.git(self.a, 'config', 'core.hooksPath', str(hooks))
        for name in ('pre-commit', 'reference-transaction'):
            hook = hooks / name
            hook.write_text('#!/bin/sh\nexit 1\n')
            hook.chmod(0o755)
        with patch.dict(os.environ, GIT_INDEX_FILE=str(alternate)), \
                patch.object(git_support, 'run_process', wraps=git_support.run_process) as commands:
            oid = self.sa.commit(head, {'result.txt': b'output\n'}, 'Private candidate')
        self.assertEqual(self.git(self.a, 'rev-parse', 'HEAD'), head)
        self.assertEqual(self.git(self.a, 'for-each-ref', '--format=%(refname) %(objectname)'), refs)
        self.assertEqual(self.git(self.a, 'worktree', 'list', '--porcelain'), worktrees)
        self.assertEqual((self.a / '.git/index').read_bytes(), index)
        self.assertEqual(alternate.read_bytes(), index)
        self.assertEqual(self.git(self.a, 'diff', '--name-only', head, oid), 'result.txt')
        self.assertEqual(list(self.sa.local.glob('commit-*')), [])
        argv = [call.args[0] for call in commands.call_args_list]
        self.assertTrue(any('fast-import' in cmd for cmd in argv))
        self.assertFalse(any(set(cmd) & {'mktree', 'commit-tree', 'checkout', 'worktree',
                                        'read-tree', 'update-index'} for cmd in argv))

    def test_commit_reads_only_affected_directories_without_a_base_snapshot(self):
        base = self.sa.commit(None, {'data/run/report.txt': b'original', 'other/untouched.txt': b'saved'}, 'Root')
        with patch.object(git_support, 'run_process', wraps=git_support.run_process) as commands:
            candidate = self.sa.commit(base, {'data/run/report.txt': b'updated'}, 'Update')
        tree_reads = [call.args[0] for call in commands.call_args_list if 'ls-tree' in call.args[0]]
        self.assertFalse(any('-r' in command for command in tree_reads))
        snapshot = Snapshot(self.sa, candidate)
        self.assertEqual(snapshot.read('data/run/report.txt'), b'updated')
        self.assertEqual(snapshot.read('other/untouched.txt'), b'saved')

    def test_commit_keeps_snapshot_parents_and_exact_staged_mode(self):
        base = self.sa.commit(None, {'dir/original': b'original'}, 'Root')
        previous = self.sa.commit(base, {'private': b'previous'}, 'Previous snapshot')
        blob = self.sa.blob(b'\x00\xff')[-1]
        missing_gitlink = '1' * len(base)
        path = 'dir/日本語 "結果" '
        changes = {'dir': None, path: ('100755', 'blob', blob),
                   'submodule': ('160000', 'commit', missing_gitlink)}
        with patch.dict(os.environ, GIT_AUTHOR_DATE='@0 +0000', GIT_COMMITTER_DATE='@1 +0000'):
            candidate = self.sa.commit(base, changes, 'Retained snapshot', previous=previous)
        self.assertEqual(self.git(self.a, 'show', '-s', '--format=%at/%ct', candidate), '0/1')
        self.assertEqual(self.git(self.a, 'rev-list', '--parents', '-n', '1', candidate).split(),
                         [candidate, base, previous])
        snapshot = Snapshot(self.sa, candidate)
        self.assertEqual(snapshot.read(path), b'\x00\xff')
        self.assertEqual(snapshot.entries, {path: ('100755', 'blob', blob),
                                            'submodule': ('160000', 'commit', missing_gitlink)})
        with self.assertRaisesRegex(TaskError, 'wrong type'):
            self.sa.commit(base, {'invalid': ('100644', 'blob', base)}, 'Invalid')

    def test_commit_preserves_binary_git_identities_and_encoding(self):
        self.git(self.a, 'config', 'i18n.commitEncoding', 'ISO-8859-1')
        with patch.dict(os.environb, {b'GIT_AUTHOR_NAME': b'C\xe9line', b'GIT_COMMITTER_NAME': b'Andr\xe9'}):
            candidate = self.sa.commit(None, {}, 'Candidate')
        raw = git(self.a, 'cat-file', 'commit', candidate, binary=True, strip=False)
        self.assertIn(b'\nauthor C\xe9line <', raw)
        self.assertIn(b'\ncommitter Andr\xe9 <', raw)
        self.assertTrue(raw.endswith(b'\nencoding ISO-8859-1\n\nCandidate\n'))

    def test_commit_preserves_git_utf8_fallback_for_legacy_identity_bytes(self):
        with patch.dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1'), \
                patch.dict(os.environb, {b'GIT_AUTHOR_NAME': b'C\xe9line ' + '日'.encode(),
                                         b'GIT_COMMITTER_NAME': b'Andr\xe9'}):
            candidate = self.sa.commit(None, {}, 'Candidate')
        self.assertEqual(self.git(self.a, 'show', '-s', '--format=%an/%cn', candidate), 'Céline 日/André')

    def test_push_rejects_history_replacement_and_invalid_remote_names(self):
        authority = self.sa.fetch()
        unrelated = self.sa.commit(None, {'other': b'value'}, 'unrelated history')
        with self.assertRaisesRegex(TaskError, 'History replacement'):
            self.sa.push(self.sa.ref, unrelated, authority)
        self.assertEqual(self.sb.fetch(), authority)
        self.assertFalse(self.sa.contains(None, authority))
        for remote in ('-origin', 'https://example.invalid/repo', 'origin/name', ''):
            with self.subTest(remote=remote), self.assertRaises(TaskError):
                Store(self.a, remote=remote)

    def test_configuration_rejects_missing_protocols_and_invalid_namespaces(self):
        config = self.sa.snapshot().json(CONTROL + '/config.json')
        invalid = [None, {}, dict(config, schema_version=1), dict(config, authority_ref='refs/heads/other'),
                   dict(config, schema_version=3), dict(config, schema_version=4, lease_protocol=1),
                   dict(config, schema_version=8), dict(config, schema_version=9), dict(config, schema_version=10),
                   dict(config, ref_prefix=''), dict(config, ref_prefix=42)]
        for number, value in enumerate(invalid):
            with self.subTest(case=number), self.assertRaises(TaskError):
                self.sa.validate_config(value)
        for version, extra in [(2, {}), (3, {'lease_protocol': 1}),
                               (4, {'lease_protocol': 1, 'generation_timeout_protocol': 1}),
                               (8, {'workspace_provenance_protocol': 1}), (9, {'workspace_provenance_protocol': 1})]:
            self.sa.validate_config(dict(config, schema_version=version, **extra))

    def test_remote_receipt_rejects_changed_request_without_local_journal(self):
        self.add()
        before = self.sa.fetch()
        with self.assertRaisesRegex(TaskError, 'another request'):
            runtime.add_task(self.sb, 'add-t', task_id='t', title='Changed')
        self.assertEqual(self.sa.fetch(), before)

    def test_definite_push_rejections_exhaust_bounded_retries_without_retaining_candidate(self):
        before = self.sa.fetch()
        error = GitFailure('fixture rejection', {'definite_rejection': True})
        with patch.object(self.sa, 'push', side_effect=error) as push, patch('task_runtime.store.time.sleep'):
            with self.assertRaisesRegex(TaskError, 'retry limit'):
                self.add()
        self.assertEqual(push.call_count, 8)
        self.assertEqual(self.sb.fetch(), before)
        journal = json.loads((self.sa.local / 'operations/add-t.json').read_text())
        self.assertNotIn('pending', journal)
        self.assertEqual(self.git(self.a, 'for-each-ref', '--format=%(refname)', 'refs/task-runtime-pending/'), '')
        self.assertEqual(self.add()['id'], 't')

    def send_output(self):
        return self.sa.transact('send-output', {'kind': 'save-report'},
            lambda snapshot: ({'reports/daily.txt': b'saved report'}, {'id': 'daily'}), accept_push=True)

    def test_candidate_missing_output_is_not_published_and_can_be_retried(self):
        before = self.sa.fetch()

        def drop_output(repo, *args, **kwargs):
            if 'fast-import' in args:
                lines = kwargs['input'].splitlines(keepends=True)
                kwargs['input'] = b''.join(line for line in lines if not line.endswith(b' "reports/daily.txt"\n'))
            return git(repo, *args, **kwargs)

        with patch('task_runtime.store.git', side_effect=drop_output), patch.object(self.sa, 'push') as push:
            with self.assertRaisesRegex(TaskError, 'tree does not match'):
                self.send_output()
            push.assert_not_called()
        self.assertEqual(self.sb.fetch(), before)
        self.assertEqual(self.send_output()['id'], 'daily')
        self.assertEqual(self.sb.snapshot().read('reports/daily.txt'), b'saved report')

    def test_later_invocation_retries_the_same_candidate_when_successful_push_is_missing(self):
        push = self.sa.push
        attempts = []

        def acknowledge_without_pushing_once(ref, candidate, expected):
            attempts.append((ref, candidate, expected))
            if len(attempts) == 1:
                return ''
            return push(ref, candidate, expected)

        with patch.object(self.sa, 'push', side_effect=acknowledge_without_pushing_once):
            self.assertEqual(self.send_output()['id'], 'daily')
            self.assertEqual(len(attempts), 1)
            self.assertEqual(self.sb.fetch(), attempts[0][2])
            self.assertEqual(self.send_output()['id'], 'daily')
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(self.sb.fetch(), attempts[0][1])

    def test_opted_in_ambiguous_push_reuses_journal_and_candidate(self):
        attempts = []
        push = self.sa.push

        def uncertain_then_accept(ref, candidate, expected):
            attempts.append((ref, candidate, expected))
            if len(attempts) == 1:
                raise GitFailure('fixture lost response', {'definite_rejection': False})
            return push(ref, candidate, expected)

        with patch.object(self.sa, 'push', side_effect=uncertain_then_accept):
            result = self.sa.transact('original', {'kind': 'progress'}, lambda snap: ({}, {'saved': True}),
                                      retry_unconfirmed=True)
        self.assertTrue(result['saved'])
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(self.sb.fetch(), attempts[0][1])

    def test_grant_requires_a_durable_receipt_before_returning_to_its_caller(self):
        with patch.object(self.sa, 'push', return_value=''), patch('task_runtime.store.time.sleep'):
            with self.assertRaisesRegex(TaskError, 'readback failed'):
                self.sa.transact('grant', {'kind': 'grant'}, lambda snap: ({}, {'granted': True}))
        self.assertIsNone(self.sb.snapshot().metadata(CONTROL + '/operations/grant.json'))

    def test_exhausted_ambiguous_push_keeps_original_request_pending(self):
        error = GitFailure('fixture lost response', {'definite_rejection': False})
        with patch.object(self.sa, 'push', side_effect=error) as sent, patch('task_runtime.store.time.sleep'):
            with self.assertRaisesRegex(TaskError, 'unknown; retry operation original'):
                self.sa.transact('original', {'kind': 'progress'}, lambda snap: ({}, {'saved': True}),
                                 retry_unconfirmed=True)
        self.assertEqual(sent.call_count, 8)
        saved = json.loads((self.sa.local / 'operations/original.json').read_text())
        self.assertEqual({call.args[1] for call in sent.call_args_list}, {saved['pending']['candidate']})

    def test_successful_push_returns_without_fetching_again(self):
        push, fetch = self.sa.push, self.sa.fetch
        sent = False

        def track_push(*args):
            nonlocal sent
            result = push(*args)
            sent = True
            return result

        def fetch_before_push(*args, **kwargs):
            self.assertFalse(sent, 'successful push fetched the remote again')
            return fetch(*args, **kwargs)

        with patch.object(self.sa, 'push', side_effect=track_push) as pushed, \
                patch.object(self.sa, 'fetch', side_effect=fetch_before_push):
            self.assertEqual(self.send_output()['id'], 'daily')
        self.assertEqual(pushed.call_count, 1)
        self.assertEqual(self.sb.fetch(), pushed.call_args.args[1])

    def test_later_invocation_can_rebuild_a_missing_candidate_after_git_gc(self):
        before = self.sa.fetch()
        with patch.object(self.sa, 'push', return_value='') as sent:
            self.assertEqual(self.send_output()['id'], 'daily')
        self.assertEqual(self.sb.fetch(), before)
        journal = json.loads((self.sa.local / 'operations/send-output.json').read_text())
        candidate = journal['pending']['candidate']
        self.assertEqual(sent.call_count, 1)
        self.git(self.a, 'prune', '--expire=now')
        self.assertEqual(git(self.a, 'cat-file', '--batch-check', input=candidate + '\n'), candidate + ' missing')
        self.assertEqual(self.send_output()['id'], 'daily')
        self.assertEqual(self.sb.snapshot().metadata(CONTROL + '/operations/send-output.json')['result']['id'], 'daily')


class IndexedSnapshotTest(RuntimeCase):
    init_options = dict(index='registry/tasks.json', task_root='work')

    def test_malformed_index_and_overlapping_directories_fail_closed(self):
        invalid = [None, [], {}, {'schema_version': 2, 'tasks': {}}, {'schema_version': 1, 'tasks': []},
                   {'schema_version': 1, 'tasks': {'Bad': 'work/a'}},
                   {'schema_version': 1, 'tasks': {'a': 'registry'}},
                   {'schema_version': 1, 'tasks': {'a': 'work/a', 'b': 'work/a'}},
                   {'schema_version': 1, 'tasks': {'a': 'work/a', 'b': 'work/a/nested'}}]
        parent = self.sa.fetch()
        for number, value in enumerate(invalid):
            commit = self.sa.commit(parent, {'registry/tasks.json': encode(value)}, 'invalid index')
            with self.subTest(case=number), self.assertRaises(TaskError):
                layout.tasks(Snapshot(self.sa, commit))
        self.assertEqual(layout.tasks(self.sa.snapshot()), {})

    def test_missing_index_entry_and_mismatched_pinned_locations_are_rejected(self):
        self.add()
        self.start()
        parent = self.sa.fetch()
        with self.assertRaisesRegex(TaskError, 'absent from the index'):
            runtime.load_task(Snapshot(self.sa, parent), 'missing')
        task = self.sa.snapshot().json('work/t/task.json')
        run = self.sa.snapshot().json('work/t/runs/r/run.json')
        for location, value, error in [('work/t/task.json', dict(task, task_path='elsewhere'), 'indexed location'),
                                       ('work/t/runs/r/run.json', dict(run, task_path='elsewhere'), 'Run location changed')]:
            commit = self.sa.commit(parent, {location: encode(value)}, 'mismatched location')
            with self.subTest(location=location), self.assertRaisesRegex(TaskError, error):
                runtime.load_run(Snapshot(self.sa, commit), 't', 'r')

    def test_registration_preserves_unowned_existing_files_and_index_data(self):
        parent = self.sa.fetch()
        candidate = self.sa.commit(parent, {'occupied/file': b'keep'}, 'unowned data')
        self.sa.push(self.sa.ref, candidate, parent)
        with self.assertRaisesRegex(TaskError, 'existing repository files'):
            runtime.add_task(self.sa, 'occupied', task_id='t', title='Task', path='occupied')
        with self.assertRaisesRegex(TaskError, 'data overlaps index'):
            runtime.add_task(self.sa, 'index-data', task_id='t', title='Task', data_path='registry')
        self.assertEqual(self.sa.snapshot().read('occupied/file'), b'keep')
        self.assertEqual(layout.tasks(self.sb.snapshot()), {})


class LayoutValidationTest(unittest.TestCase):
    def test_settings_reject_schema_mismatch_reserved_paths_and_index_file_ancestors(self):
        for value in [None, 1, '.GIT/config', '.task-system', '.task-system/x']:
            with self.subTest(path=value), self.assertRaises(TaskError):
                layout.path(value)
        options = {'index': 'registry/tasks.json', 'task_root': 'work'}
        invalid = [{'schema_version': 5}, {'schema_version': 2, 'layout': options},
                   {'schema_version': 5, 'layout': []},
                   {'schema_version': 5, 'layout': dict(options, extra=True)},
                   {'schema_version': 5, 'layout': dict(options, task_root='registry/tasks.json')},
                   {'schema_version': 5, 'layout': dict(options, task_root='registry/tasks.json/child')}]
        for config in invalid:
            with self.subTest(config=config), self.assertRaises(TaskError):
                layout.settings(config)
        self.assertIsNone(layout.settings({'schema_version': 2}))
        self.assertEqual(layout.settings({'schema_version': 5, 'layout': options}), options)
        self.assertEqual(layout.settings({'schema_version': 6, 'layout': options}), options)
        self.assertIsNone(layout.settings({'schema_version': 6}))
