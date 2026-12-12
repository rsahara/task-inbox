"""Private issue snapshots and conditional batch publication."""

import copy
import uuid

from . import Error, identifier
from .git import ISSUES, PushError, Transport


def issue_id(key):
    try:
        if str(uuid.UUID(key)) == key:
            return key
    except (ValueError, TypeError, AttributeError):
        pass
    raise Error("invalid_issue_id")


def validate(doc):
    if (not isinstance(doc.get("title"), str) or not doc["title"].strip()
            or not isinstance(doc.get("state"), str) or not doc["state"]
            or type(doc.get("revision")) is not int or doc["revision"] < 1
            or not isinstance(doc.get("data"), dict)):
        raise Error("invalid_issue")
    who = doc.get("assignee")
    if who is not None:
        if not isinstance(who, dict):
            raise Error("invalid_assignee")
        identifier(who.get("task_repo"))
        identifier(who.get("task_id"))


class Inbox:
    def __init__(self, store: Transport, lease=None, state=None):
        if lease and lease.store is not store:
            raise Error("wrong_issue_repo")
        self.store = store
        self.lease = lease
        self.state = state if state is not None else {}
        self.base = self.state.setdefault("base", {})
        self.pending = self.state.setdefault("pending", {})

    def _read(self, keys=None):
        refs = [ISSUES + key for key in keys] if keys is not None else [ISSUES + "*"]
        fetched = self.store.fetch(refs)
        documents = self.store.documents(list(fetched.values()), "issue.json")
        fresh = {}
        for (ref, tip), doc in zip(fetched.items(), documents, strict=True):
            key = issue_id(ref.removeprefix(ISSUES))
            if key != doc.get("issue_id"):
                raise Error("issue_id_mismatch")
            validate(doc)
            fresh[key] = [tip, doc]
        # Never replace a staged edit's expected OID on refresh.
        selected = list(self.base) if keys is None else keys
        for key in selected:
            if key not in self.pending:
                self.base.pop(key, None)
        self.base.update({k: v for k, v in fresh.items() if k not in self.pending})
        if keys is None:
            self.state["complete"] = True

    def get(self, *keys, refresh=False):
        keys = list(dict.fromkeys(issue_id(k) for k in keys))
        if not keys:
            if refresh or not self.state.get("complete"):
                self._read()
            keys = sorted(set(self.base) | set(self.pending))
        else:
            needed = [k for k in keys if refresh or (k not in self.base and k not in self.pending)]
            if needed:
                self._read(needed)
        docs = []
        for key in keys:
            if key in self.pending:
                value = self.pending[key]
            elif key in self.base:
                value = self.base[key][1]
            else:
                continue
            if value is not None:
                docs.append(copy.deepcopy(value))
        return docs

    def create(self, title, *, state="open", data=None, assignee=None):
        key = str(uuid.uuid4())
        doc = dict(issue_id=key, title=title, state=state, revision=1,
                   data={} if data is None else data, assignee=assignee)
        validate(doc)
        self.pending[key] = copy.deepcopy(doc)
        return doc

    def _require(self, key):
        docs = self.get(key)
        if not docs:
            raise Error("issue_missing", issue_id=key)
        return docs[0]

    def update(self, key, **fields):
        if not fields or fields.keys() - {"title", "state", "data", "assignee"}:
            raise Error("invalid_fields")
        doc = self._require(key)
        if key not in self.pending:
            doc["revision"] += 1
        doc.update(fields)
        validate(doc)
        self.pending[key] = copy.deepcopy(doc)
        return doc

    def close(self, key):
        self._require(key)
        if key in self.base:
            self.pending[key] = None
        else:
            del self.pending[key]

    def discard(self, *keys):
        for key in keys or list(self.pending):
            self.pending.pop(issue_id(key), None)
            self.base.pop(key, None)
        self.state["complete"] = False

    def push(self):
        if not self.pending:
            return []
        changes = {}
        for key, doc in self.pending.items():
            previous = self.base[key][0] if key in self.base else None
            candidate = self.store.snapshot("issue.json", doc) if doc is not None else None
            changes[ISSUES + issue_id(key)] = (previous, candidate)
        if self.lease:
            self.lease.publish(changes)
        else:
            try:
                self.store.push(changes, atomic=False)
            except PushError as exc:
                confirmed = set(exc.confirmed)
                if exc.uncertain:
                    try:
                        tips = self.store.fetch(sorted(exc.uncertain))
                        confirmed.update(ref for ref in exc.uncertain
                                         if tips.get(ref) == changes[ref][1])
                    except Error:
                        pass
                self._accept(changes, confirmed)
                if self.pending:
                    raise Error(exc.code, saved=sorted(r[len(ISSUES):] for r in confirmed),
                                pending=sorted(self.pending)) from exc
                return [r[len(ISSUES):] for r in changes]
        return self._accept(changes, changes)

    def _accept(self, changes, refs):
        saved = []
        for ref in refs:
            key = ref[len(ISSUES):]
            value = self.pending.pop(key)
            if value is None:
                self.base.pop(key, None)
            else:
                self.base[key] = [changes[ref][1], value]
            saved.append(key)
        return saved
