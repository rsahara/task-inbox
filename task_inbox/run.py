"""The entry configuration, local scheduler and optional notification tags."""

import re
import uuid
from dataclasses import dataclass, field

from . import Error, identifier
from .git import MAIN, TAGS, PushError, Transport, oid, source_branch
from .issues import Inbox
from .lease import Lease


def configuration(store):
    tip = store.fetch([MAIN])[MAIN]
    config, = store.documents([tip], "task-inbox.json")
    identifier(config.get("issue_repo"))
    repos = config.get("task_repos", {})
    if not isinstance(repos, dict):
        raise Error("invalid_configuration")
    for key, settings in repos.items():
        identifier(key)
        if not isinstance(settings, dict) or settings.keys() - {"branch"}:
            raise Error("invalid_configuration")
        source_branch(settings.get("branch", "main"))
    entries = config.get("entrypoints")
    if not isinstance(entries, dict):
        raise Error("invalid_configuration")
    for key, target in entries.items():
        identifier(key)
        if not isinstance(target, dict):
            raise Error("invalid_configuration")
        identifier(target.get("task_repo"))
        identifier(target.get("task_id"))
    return config, tip


def entry_target(config, entry):
    target = config["entrypoints"].get(identifier(entry))
    if not target:
        raise Error("unknown_entry", entry=entry)
    return target


def notify(store, entry):
    config, tip = configuration(store)
    entry_target(config, entry)
    tag = TAGS + entry + "/" + uuid.uuid4().hex
    store.push({tag: (None, tip)}, atomic=False)
    return tag


def consume_tag(store, name, sha):
    match = re.fullmatch(r"task-inbox/notify/([a-z0-9][a-z0-9_-]*)/([a-f0-9]+)", name)
    if not match:
        raise Error("invalid_notification")
    ref = "refs/tags/" + name
    expected = oid(sha)
    try:
        store.push({ref: (expected, None)}, atomic=False)
    except PushError as exc:
        return match[1], exc.code
    return match[1], None


@dataclass
class Step:
    task_id: str
    batches: list[dict] = field(default_factory=list)


class Run:
    """One local run. Call tick regularly while running custom workers."""

    @classmethod
    def start(cls, store: Transport, entry, params=None, **options):
        config, _ = configuration(store)
        return cls(store, config, entry, params, **options)

    def __init__(self, store, config, entry, params=None, **options):
        target = entry_target(config, entry)
        if params is not None and not isinstance(params, dict):
            raise Error("invalid_params")
        self.task_repo = target["task_repo"]
        settings = config.get("task_repos", {}).get(self.task_repo, {})
        self.source_branch = settings.get("branch", "main")
        self.issue_repo = config["issue_repo"]
        self.current = Step(target["task_id"], [params if params is not None else {}])
        self.waiting = {}
        self.priorities = {}
        self.attempted = [self.current.task_id]
        self.skipped = []
        self.done = False
        options.setdefault("minutes", config.get("run_timeout_minutes", 120))
        self.lease = Lease(store, entry, **options)
        self.issues = Inbox(store, self.lease)

    def tick(self):
        self.lease.tick()

    def queue(self, task, params=None):
        self.lease.check()
        if isinstance(task, dict):
            if task.get("task_repo") != self.task_repo:
                raise Error("unsupported_task_repo")
            task = task.get("task_id")
        identifier(task)
        if self.priorities and task not in self.priorities:
            raise Error("unknown_task", task=task)
        if params is not None and not isinstance(params, dict):
            raise Error("invalid_params")
        if task in self.attempted:
            self.skipped.append(task)
            return False
        step = self.waiting.setdefault(task, Step(task))
        step.batches.append(params if params is not None else {})
        return True

    def next(self, outcome="success", successors=()):
        if self.done:
            raise Error("run_finished")
        if outcome == "success":
            self.lease.check()
            if self.issues.pending:
                raise Error("unpublished_changes", pending=sorted(self.issues.pending))
            for target, params in successors:
                self.queue(target, params)
            if self.waiting:
                # Dict order supplies FIFO when priority values match.
                task = min(self.waiting, key=lambda key: self.priorities.get(key, 100))
                self.current = self.waiting.pop(task)
                self.attempted.append(task)
                self.issues = Inbox(self.lease.store, self.lease)
                return self.current
        elif outcome not in ("failure", "cancelled", "timed_out"):
            raise Error("invalid_outcome")
        self.waiting.clear()
        self.done = True
        try:
            self.lease.release()
        except Error as exc:
            raise Error("release_failed", reason=exc.code) from exc
        return None
