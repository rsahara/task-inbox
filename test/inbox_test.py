"""Black-box and protocol tests using disposable bare remotes and depth-one clones."""

import concurrent.futures
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from task_inbox import Error
from task_inbox.git import Git, ISSUES, MAIN, RUNTIME, TAGS, PushError, source_branch
from task_inbox.issues import Inbox
from task_inbox.lease import Lease
from task_inbox.run import Run, configuration, consume_tag, notify

BIN = str(Path(__file__).resolve().parents[1] / "bin/task-inbox")
ENTRY = {"task_repo": "defs", "task_id": "intake"}
CONFIG = {"issue_repo": "cases", "entrypoints": {"feedback": ENTRY, "report": ENTRY}}


def git(path, *args):
    result = subprocess.run(["git", *args], cwd=path, text=True, capture_output=True)
    if result.returncode:
        raise AssertionError(result.stderr)
    return result.stdout.strip()


def commit(path, **files):
    for name, content in files.items():
        (path / name).write_text(content if isinstance(content, str) else json.dumps(content))
    git(path, "add", ".")
    git(path, "commit", "-qm", "sample")
    git(path, "push", "-q", "origin", "HEAD:main")
    return git(path, "rev-parse", "HEAD")


def cli(repo, *args, code=0, stdin=None):
    p = subprocess.run([BIN, "--repo", str(repo), *args], input=stdin,
                       capture_output=True, text=True, timeout=20)
    if p.returncode != code:
        raise AssertionError((args, p.returncode, p.stdout, p.stderr))
    return json.loads((p.stderr if code else p.stdout).strip().splitlines()[-1])


class Trace(Git):
    drop = False

    def __init__(self, repo):
        super().__init__(repo)
        self.calls = []

    def fetch(self, refs):
        self.calls.append("read")
        return super().fetch(refs)

    def push(self, changes, *, atomic):
        self.calls.append("batch" if atomic else "write")
        super().push(changes, atomic=atomic)
        if self.drop:
            self.drop = False
            raise PushError("push_unknown", uncertain=changes)


class Local(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, GIT_AUTHOR_NAME="Example", GIT_COMMITTER_NAME="Example",
                         GIT_AUTHOR_EMAIL="user@example.invalid", GIT_COMMITTER_EMAIL="user@example.invalid",
                         GIT_CONFIG_GLOBAL=os.devnull)
        env.start()
        self.addCleanup(env.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.remote, self.seed = self.repository("cases")
        self.main = commit(self.seed, **{"task-inbox.json": CONFIG})
        self.a = self.clone("a")
        self.b = self.clone("b")
        self.store = Trace(self.a)
        self.other = Git(self.b)
        self.now = 1000

    def repository(self, name):
        bare = self.root / (name + ".git")
        git(self.root, "init", "-q", "--bare", "-b", "main", str(bare))
        seed = self.clone(name + "-seed", bare)
        return bare, seed

    def clone(self, name, bare=None):
        path = self.root / name
        git(self.root, "clone", "-q", "--depth=1", "--no-tags", (bare or self.remote).as_uri(), str(path))
        return path

    def tip(self, ref):
        return git(self.remote, "for-each-ref", "--format=%(objectname)", ref)

    def clock(self):
        return self.now

    def test_batch_read_close_and_prune(self):
        inbox = Inbox(self.store)
        self.assertEqual(inbox.get(), [])
        keys = [inbox.create(f"Item {i}")["issue_id"] for i in range(10)]
        key = keys[0]
        inbox.update(key, state="edited")
        inbox.update(key, title="updated")
        self.assertEqual(inbox.get(key)[0]["revision"], 1)
        inbox.push()
        self.assertEqual(inbox.push(), [])
        self.assertEqual(self.store.calls, ["read", "write"])
        self.assertEqual(len(inbox.get(refresh=True)), 10)
        for k in keys:
            self.assertEqual(git(self.remote, "rev-list", "--count", ISSUES+k), "1")
        second = Inbox(self.other)
        self.assertEqual(len(second.get(*keys)), 10)
        for k in keys:
            second.close(k)
        second.push()
        self.assertEqual(inbox.get(*keys, refresh=True), [])
        self.assertEqual(inbox.get(refresh=True), [])
        self.assertEqual(self.tip(MAIN), self.main)
        self.assertEqual(git(self.a, "rev-parse", "--is-shallow-repository"), "true")

    def test_partial_success_preserve_original_across_refresh(self):
        a, b = Inbox(self.store), Inbox(self.other)
        k, j = [a.create(n)["issue_id"] for n in ("first", "second")]
        a.push()
        a.update(k, state="stale")
        a.close(j)
        b.update(k, state="winner")
        b.push()
        self.assertEqual(a.get(k, refresh=True)[0]["state"], "stale")
        with self.assertRaisesRegex(Error, "conflict"):
            a.push()
        self.assertEqual(list(a.pending), [k])
        self.assertFalse(self.tip(ISSUES + j))
        a.discard(k)
        self.assertEqual(a.get(k)[0]["state"], "winner")

    def test_issue_data_on_stdin(self):
        payload = {"text": "確認" * 30000}
        doc = cli(self.a, "issue", "create", "large", "--data", "-",
                  stdin=json.dumps(payload, ensure_ascii=False))
        self.assertEqual(doc["data"], payload)
        key = doc["issue_id"]
        updated = cli(self.a, "issue", "update", key, "--data", "-", stdin='{"version":2}')
        self.assertEqual(updated["data"], {"version": 2})
        for bad, error in (("", "invalid_json"), ("{", "invalid_json"),
                           ("[]", "invalid_issue"), ("null", "invalid_issue")):
            self.assertEqual(cli(self.a, "issue", "update", key, "--data", "-",
                                 stdin=bad, code=1)["error"], error)
        cli(self.a, "issue", "push")
        self.assertEqual(cli(self.b, "issue", "get", key)[0]["data"], {"version": 2})

    def test_external_cli_and_dirty(self):
        k = cli(self.a, "issue", "create", "hello", "--data", '{"n":1}')["issue_id"]
        self.assertEqual(cli(self.a, "issue", "get", k)[0]["data"], {"n": 1})
        cli(self.a, "issue", "update", k, "--assignee", "defs/intake")
        self.assertFalse(self.tip(ISSUES+k))
        self.assertEqual(cli(self.a, "issue", "push")["saved"], [k])
        self.assertEqual(cli(self.b, "issue", "list")[0]["assignee"], ENTRY)
        cli(self.b, "issue", "close", k)
        cli(self.b, "issue", "push")
        self.assertEqual(cli(self.a, "issue", "list", "--refresh"), [])
        run = Run(self.store, CONFIG, "feedback")
        key = run.issues.create("never sent")["issue_id"]
        with self.assertRaisesRegex(Error, "unpublished_changes"):
            run.next()
        run.issues.close(key)
        self.assertEqual(self.store.calls, ["read", "write"])
        run.next()
        self.assertEqual(self.store.calls, ["read", "write", "write"])

    def test_runtime_traffic_and_scheduler(self):
        run = Run(self.store, CONFIG, "feedback", clock=self.clock)
        run.priorities = {"first": 2, "second": 2, "urgent": 1, "intake": 1}
        self.assertFalse(run.queue("intake"))
        with self.assertRaisesRegex(Error, "unsupported_task_repo"):
            run.queue({"task_repo": "other", "task_id": "first"})
        run.queue("first", {"n": 1})
        run.queue("second")
        run.queue("first", {"n": 2})
        self.assertEqual(run.next(successors=[("urgent", {})]).task_id, "urgent")
        self.assertEqual(run.next().batches, [{"n": 1}, {"n": 2}])
        self.assertEqual(run.next().task_id, "second")
        self.assertIsNone(run.next())
        self.assertEqual(self.store.calls, ["read", "write", "write"])
        self.assertEqual(git(self.remote, "rev-list", "--count", RUNTIME+"feedback"), "1")

    def test_atomic_conflict_then_release(self):
        run = Run.start(self.store, "feedback", clock=self.clock)
        k, j = [run.issues.create(n)["issue_id"] for n in ("A", "B")]
        before = run.lease.doc["expires"]
        self.now += 100
        run.issues.push()
        self.assertEqual(run.lease.doc["expires"], before)
        first_tip = run.lease.tip
        run.issues.close(k)
        run.issues.update(j, state="mine")
        other = Inbox(self.other)
        other.update(j, state="other")
        other.push()
        with self.assertRaisesRegex(Error, "conflict"):
            run.issues.push()
        self.assertEqual(run.lease.tip, first_tip)
        self.assertEqual(self.tip(run.lease.ref), first_tip)
        self.assertTrue(self.tip(ISSUES + k))
        self.assertEqual(len(run.issues.pending), 2)
        run.issues.discard(j)
        run.issues.push()
        self.assertFalse(self.tip(ISSUES + k))
        self.now += 200
        run.tick()
        run.next()
        self.assertEqual(self.store.calls, ["read", "read", "write", "batch",
                                            "batch", "read", "batch", "write", "write"])

    def test_ownership_and_timeout(self):
        lease = Lease(self.store, "feedback", clock=self.clock)
        with self.assertRaisesRegex(Error, "busy"):
            Lease(self.store, "feedback", clock=self.clock)
        independent = Lease(self.other, "report", clock=self.clock)
        independent.release()
        with self.assertRaisesRegex(Error, "wrong_issue_repo"):
            Inbox(self.other, lease)
        delayed = Inbox(self.store, lease)
        k = delayed.create("late")["issue_id"]
        newer = Lease(self.other, "feedback", clock=lambda: 1910)
        self.assertEqual(newer.doc["generation"], 2)
        with self.assertRaisesRegex(Error, "lease_lost"):
            delayed.push()
        with self.assertRaisesRegex(Error, "lease_lost"):
            lease.release()
        self.assertFalse(self.tip(ISSUES + k))
        self.assertEqual(self.tip(newer.ref), newer.tip)
        newer.release()
        fresh = Lease(self.store, "feedback", clock=self.clock)
        for i in range(23):
            self.now += 300
            fresh.tick()
        self.assertEqual(fresh.doc["expires"], 8200)
        self.now = 8200
        with self.assertRaisesRegex(Error, "timed_out"):
            fresh.tick()
        fresh.release()

    def test_missed_renewal(self):
        lease = Lease(self.store, "report", clock=self.clock)
        self.now += 300
        with patch.object(self.store, "push", side_effect=PushError("push_rejected")):
            lease.tick()
            self.assertEqual(lease.doc["expires"], 1900)
        self.now += 300
        lease.tick()
        self.assertEqual(lease.doc["expires"], 2500)
        self.now = 2500
        with self.assertRaisesRegex(Error, "lease_expired"):
            lease.tick()

    def test_lost_replies(self):
        self.store.drop = True
        run = Run(self.store, CONFIG, "feedback", clock=self.clock)
        self.store.drop = True
        k = run.issues.create("saved")["issue_id"]
        run.issues.push()
        self.assertEqual(run.issues.push(), [])
        self.assertTrue(self.tip(ISSUES+k))
        self.now += 300
        self.store.drop = True
        run.tick()
        self.store.drop = True
        run.next()
        self.assertEqual(self.store.calls.count("batch"), 1)
        self.assertEqual(self.store.calls.count("write"), 3)
        self.assertEqual(self.store.calls.count("read"), 5)

    def test_unsupported_atomic(self):
        git(self.remote, "config", "receive.advertiseAtomic", "false")
        run = Run(self.store, CONFIG, "feedback")
        k = run.issues.create("no fallback")["issue_id"]
        with self.assertRaisesRegex(Error, "atomic_unsupported"):
            run.issues.push()
        self.assertFalse(self.tip(ISSUES+k))
        run.next("failure")

    def test_racing_claims(self):
        barrier = threading.Barrier(2)

        def start(store):
            fetch = store.fetch
            def simultaneous(refs):
                result = fetch(refs)
                if not result:
                    barrier.wait(timeout=5)
                return result
            with patch.object(store, "fetch", simultaneous):
                try:
                    return Lease(store, "feedback").owner
                except Error as exc:
                    return exc.code
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            winners = list(executor.map(start, (self.store, self.other)))
        self.assertEqual(winners.count("busy"), 1)
        doc, = self.store.documents([self.store.fetch([RUNTIME+"feedback"])[RUNTIME+"feedback"]],
                                    "runtime.json")
        self.assertIn(doc["owner"], winners)

    def test_notification(self):
        tags = [notify(self.store, "feedback") for i in range(2)]
        self.assertNotEqual(*tags)
        for ref in tags:
            self.assertTrue(ref.startswith(TAGS))
            self.assertEqual(self.tip(ref), self.main)
            self.assertEqual(consume_tag(self.other, ref[10:], self.main), ("feedback", None))
            self.assertFalse(self.tip(ref))
        self.assertEqual(self.tip(MAIN), self.main)
        with self.assertRaisesRegex(Error, "unknown_entry"):
            notify(self.store, "missing")
        with self.assertRaisesRegex(Error, "invalid_notification"):
            consume_tag(self.store, "main", self.main)
        with self.assertRaisesRegex(Error, "invalid_id"):
            Lease(self.store, "bad/name")

    def test_reject_duplicate_configuration(self):
        commit(self.seed, **{"task-inbox.json": '{"entrypoints":{},"entrypoints":{}}'})
        with self.assertRaisesRegex(Error, "duplicate_key"):
            configuration(self.store)

    def test_configured_branch_is_shallow_and_does_not_fall_back(self):
        bare, seed = self.repository("defs")
        main = commit(seed, **{"tasks.json": {"intake": {"command": ["false"]}}})
        source = self.clone("source", bare)
        git(seed, "switch", "--orphan", "v2")
        git(seed, "commit", "--allow-empty", "-qm", "root")
        script = ('import json,os; data=json.load(open(os.environ["TASK_INBOX_INPUT"])); '
                  'assert data["source_branch"] == "v2"')
        (seed / "tasks.json").write_text(json.dumps({
            "intake": {"command": ["python3", "-c", script]}}))
        git(seed, "add", "tasks.json")
        git(seed, "commit", "-qm", "second revision")
        git(seed, "push", "-q", "origin", "HEAD:refs/heads/v2")
        config = dict(CONFIG, task_repos={"defs": {"branch": "v2"}})
        issue_main = commit(self.seed, **{"task-inbox.json": config})
        args = ("run", "start", "feedback", "--source", f"defs={source}")
        result = cli(self.a, *args, "--params", '{"branch":"main"}')
        self.assertEqual(result["tasks"], ["intake"])
        self.assertEqual(git(source, "rev-parse", "HEAD"), git(seed, "rev-parse", "HEAD"))
        self.assertEqual(git(source, "rev-list", "--count", "HEAD"), "1")
        self.assertEqual(git(bare, "rev-parse", MAIN), main)
        self.assertEqual(self.tip(MAIN), issue_main)
        self.assertFalse(self.tip(ISSUES))
        git(seed, "push", "-q", "origin", ":refs/heads/v2")
        self.assertEqual(cli(self.a, *args, code=1)["error"], "branch_not_found")
        Lease(self.other, "feedback").release()

    def test_source_branch_validation_before_lease(self):
        self.assertEqual(source_branch("release/v2.1"), "release/v2.1")
        for value in (None, 1, "", "HEAD", "refs/tags/v2", "v2*", "v2:other", "-b",
                      "main\nref=evil", "a//b", "a..b", "a/.git", "a.lock/b", "v2."):
            with self.subTest(value=value), self.assertRaisesRegex(Error, "invalid_source_branch"):
                source_branch(value)
        for repos in ([], {"defs": "v2"}, {"defs": {"branh": "v2"}}, {"defs": {"branch": "*"}}):
            commit(self.seed, **{"task-inbox.json": dict(CONFIG, task_repos=repos)})
            with self.assertRaisesRegex(Error, "invalid_configuration|invalid_source_branch"):
                Run.start(self.store, "feedback")
            self.assertFalse(self.tip(RUNTIME))

    def test_worker_handoff_in_separate_source(self):
        bare, seed = self.repository("defs")
        worker = r'''
import json, os, subprocess
from pathlib import Path
payload = json.loads(Path(os.environ["TASK_INBOX_INPUT"]).read_text())
assert payload["source_branch"] == "main"
def call(*args):
    return json.loads(subprocess.check_output([os.environ["TASK_INBOX"], *args]))
def queue(name, value):
    return call("queue", name, "--params", json.dumps(value))
if payload["task_id"] == "intake":
    [case] = call("issue", "list")
    key = case["issue_id"]
    call("issue", "update", key, "--assignee", "defs/review", "--state", "ready")
    assert call("issue", "push") == {"saved": [key]}
    queue("last", {"flag": True})
    queue("review", {"issues": [key]})
    queue("review", {"extra": "second batch"})
    assert not queue("intake", {})["queued"]
elif payload["task_id"] == "review":
    first, second = payload["batches"]
    assert second == {"extra": "second batch"}
    [case] = call("issue", "get", *first["issues"])
    assert case["state"] == "ready"
    assert case["assignee"]["task_id"] == "review"
    call("issue", "close", case["issue_id"])
    call("issue", "push")
else:
    assert payload["batches"] == [{"flag": True}]
'''
        tasks = {name: {"command": ["python3", "worker.py"], "priority": n}
                 for name, n in (("intake", 0), ("last", 3), ("review", 1))}
        source_sha = commit(seed, **{"tasks.json": tasks, "worker.py": worker})
        source = self.clone("source", bare)
        case = cli(self.b, "issue", "create", "サンプル")
        cli(self.b, "issue", "push")
        tag = cli(self.b, "notify", "feedback")["tag"]
        result = cli(self.a, "run", "start", "--source", f"defs={source}",
                     "--notification", tag[10:], self.main)
        self.assertEqual(result["tasks"], ["intake", "review", "last"])
        self.assertEqual(result["skipped"], ["intake"])
        self.assertFalse(self.tip(ISSUES + case["issue_id"]))
        self.assertFalse(self.tip(tag))
        self.assertEqual(self.tip(MAIN), self.main)
        self.assertEqual(git(bare, "rev-parse", MAIN), source_sha)
        self.assertEqual(git(bare, "for-each-ref", "--format=%(refname)"), MAIN)
        self.assertEqual(git(source, "status", "--porcelain"), "")

    def shared(self, command):
        config = {"issue_repo": "cases", "entrypoints": {
            "report": {"task_repo": "cases", "task_id": "report"}}}
        return commit(self.seed, **{"task-inbox.json": config,
                                  "tasks.json": {"report": {"command": command}}})

    def test_data_only_and_cli_busy(self):
        sha = self.shared(["python3", "-c", "pass"])
        holder = Lease(self.other, "report")
        self.assertEqual(cli(self.a, "run", "start", "report", code=3)["error"], "busy")
        holder.release()
        self.assertEqual(cli(self.a, "run", "start", "report")["tasks"], ["report"])
        self.assertEqual(self.tip(MAIN), sha)
        self.assertEqual(git(self.a, "rev-parse", "HEAD"), sha)
        self.assertFalse(self.tip(ISSUES))

    def test_dirty_worker_fails_and_releases(self):
        self.shared(["python3", "-c", 'import subprocess,os; subprocess.check_call('
                     '[os.environ["TASK_INBOX"],"issue","create","unsent"])'])
        result = cli(self.a, "run", "start", "report", code=1)
        self.assertEqual(result["error"], "unpublished_changes")
        self.assertFalse(self.tip(ISSUES))
        Lease(self.other, "report").release()

    def test_timeout_during_worker_and_renewal(self):
        from task_inbox.runner import execute
        self.shared(["python3", "-c", "import time; time.sleep(30)"])
        real = Lease.__init__
        def short_lease(obj, *args, **kwargs):
            real(obj, *args, **kwargs)
            obj.deadline = time.time() + 1.5
            obj.interval = 0.4
            obj.renew_at = time.time() + 0.4
        started = time.monotonic()
        with patch.object(Lease, "__init__", short_lease):
            with self.assertRaisesRegex(Error, "timed_out"):
                execute(self.store, "report", {}, {})
        self.assertLess(time.monotonic() - started, 10)
        self.assertGreater(self.store.calls.count("write"), 2)
        Lease(self.other, "report").release()

    def test_crash_recovery(self):
        run = Run(self.store, CONFIG, "feedback", clock=self.clock)
        key = run.issues.create("durable", assignee={"task_repo": "defs", "task_id": "review"})["issue_id"]
        run.issues.push()
        run.queue("review", {"issues": [key]})
        self.now += 910
        next_run = Run(self.other, CONFIG, "feedback", clock=self.clock)
        self.assertEqual(next_run.waiting, {})
        self.assertEqual(next_run.current.task_id, "intake")
        self.assertEqual(next_run.issues.get(key)[0]["assignee"]["task_id"], "review")
        next_run.next()

    def test_recover_when_renewal_and_readback_both_lose_connection(self):
        lease = Lease(self.store, "feedback", clock=self.clock)
        initial = lease.tip
        self.now += 300
        self.store.drop = True
        with patch.object(self.store, "fetch", side_effect=Error("fetch_failed")):
            lease.tick()
        self.assertEqual(lease.tip, initial)
        self.assertEqual(lease.doc["expires"], 1900)
        self.assertNotEqual(self.tip(lease.ref), initial)
        self.now += 300
        lease.tick()
        self.assertEqual(lease.doc["expires"], 2500)
        lease.release()

    def test_unknown_external_push_is_reconciled_only_on_failure(self):
        inbox = Inbox(self.store)
        key = inbox.create("new")["issue_id"]
        self.store.drop = True
        self.assertEqual(inbox.push(), [key])
        self.assertEqual(inbox.push(), [])
        self.assertEqual(self.store.calls, ["write", "read"])
        inbox.close(key)
        self.store.drop = True
        self.assertEqual(inbox.push(), [key])
        self.assertFalse(self.tip(ISSUES+key))

    def test_new_source_main_each_step_and_dirty_clone(self):
        self.shared(["python3", "-c", "pass"])
        before = self.store.checkout()
        after = self.shared(["python3", "-c", "print(1)"])
        self.assertNotEqual(before, after)
        self.assertEqual(self.store.checkout(), after)
        (self.a / "local.txt").write_text("local edits")
        with self.assertRaisesRegex(Error, "dirty_source"):
            self.store.checkout()
        self.assertEqual((self.a / "local.txt").read_text(), "local edits")

    def test_lease_scope_is_per_issue_repo(self):
        another, seed = self.repository("another")
        commit(seed, **{"task-inbox.json": dict(CONFIG, issue_repo="another")})
        other = Git(self.clone("second", another))
        first = Run.start(self.store, "feedback")
        second = Run.start(other, "feedback")
        self.assertNotEqual(first.lease.owner, second.lease.owner)
        first.next()
        second.next()

    def test_failed_worker_does_not_launch_successors(self):
        config = dict(CONFIG, entrypoints={"report": {"task_repo": "cases", "task_id": "report"}})
        code = ('import subprocess,os; subprocess.check_call([os.environ["TASK_INBOX"],'
                '"queue","unused"]); raise SystemExit(7)')
        tasks = {"report": {"command": ["python3", "-c", code]},
                 "unused": {"command": ["python3", "-c", "open('started', 'w').close()"]}}
        commit(self.seed, **{"task-inbox.json": config, "tasks.json": tasks})
        result = cli(self.a, "run", "start", "report", code=1)
        self.assertEqual(result["error"], "worker_failed")
        self.assertEqual(result["exit"], 7)
        self.assertFalse((self.a / "started").exists())
        Lease(self.other, "report").release()

    def test_invalid_worker_inputs(self):
        self.assertEqual(cli(self.a, "issue", "create", "bad", "--data",
                             '{"value":NaN}', code=1)["error"], "invalid_json")
        self.assertEqual(cli(self.a, "issue", "create", "bad", "--assignee",
                             "defs/path/task", code=1)["error"], "invalid_task_reference")
        self.assertEqual(cli(self.a, "queue", "intake", code=1)["error"], "no_run")
        self.assertEqual(cli(self.a, "run", "start", "feedback", code=1)["error"],
                         "source_required")
        self.assertEqual(self.tip(RUNTIME), "")

    def test_reclaim_race_and_stale_release(self):
        first = Lease(self.store, "report", clock=self.clock)
        self.now += 910
        barrier = threading.Barrier(2)

        def start(store):
            fetch = store.fetch
            def simultaneous(refs):
                result = fetch(refs)
                if result.get(first.ref) == first.tip:
                    barrier.wait(timeout=5)
                return result
            with patch.object(store, "fetch", simultaneous):
                try:
                    return Lease(store, "report", clock=self.clock)
                except Error as exc:
                    self.assertEqual(exc.code, "busy")
                    return None

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            claims = list(executor.map(start, (self.store, self.other)))
        winner, = [claim for claim in claims if claim is not None]
        self.assertEqual(winner.doc["generation"], 2)
        with self.assertRaisesRegex(Error, "lease_lost"):
            first.release()
        self.assertEqual(winner.tip, self.tip(first.ref))
        winner.release()
