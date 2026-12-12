"""A single entry lease. Only the supervising process writes this state."""

import math
import time
import uuid

from . import Error, identifier
from .git import ISSUES, RUNTIME, PushError, Transport


def read(store, ref):
    tip = store.fetch([ref]).get(ref)
    if tip is None:
        return None, {"state": "idle", "generation": 0, "revision": 0}
    doc, = store.documents([tip], "runtime.json")
    if (doc.get("state") not in ("idle", "active")
            or any(type(doc.get(k)) is not int for k in ("generation", "revision"))):
        raise Error("invalid_runtime")
    if doc["state"] == "active":
        if (not doc.get("owner") or not all(isinstance(doc.get(k), (float, int))
                                            and math.isfinite(doc[k])
                                            for k in ("expires", "deadline"))):
            raise Error("invalid_runtime")
    return tip, doc


class Lease:
    interval = 300
    ttl = 900
    margin = 5

    def __init__(self, store: Transport, entry, *, minutes=120, clock=time.time):
        self.store = store
        self.entry = identifier(entry)
        self.ref = RUNTIME + self.entry
        self.clock = clock
        self.owner = uuid.uuid4().hex
        self.lost = False
        self._uncertain_renewal = None
        self.tip, old = read(store, self.ref)
        now = clock()
        if old["state"] == "active" and now < old["expires"] + self.margin:
            raise Error("busy", expires=old["expires"])
        if type(minutes) is not int or minutes <= 0:
            raise Error("invalid_timeout")
        self.deadline = now + minutes * 60
        self._stop_at = time.monotonic() + minutes * 60
        self.doc = old
        claim = dict(state="active", owner=self.owner, generation=old["generation"] + 1,
                     deadline=self.deadline, expires=min(now + self.ttl, self.deadline))
        self._write(claim, claiming=True)
        self.renew_at = now + self.interval
        self.check()

    def check(self):
        now = self.clock()
        if now >= self.deadline or time.monotonic() >= self._stop_at:
            raise Error("timed_out")
        if self.lost or self.doc.get("owner") != self.owner:
            raise Error("lease_lost")
        expiry = self.doc["expires"]
        if expiry < self.deadline and now >= expiry - self.margin:
            raise Error("lease_expired")

    def _resolve_renewal(self):
        if self._uncertain_renewal is None:
            return
        old_candidate = self._uncertain_renewal
        actual, doc = read(self.store, self.ref)
        if actual == old_candidate:
            self.doc, self.tip = doc, actual
        elif actual != self.tip:
            self.lost = True
            raise Error("lease_lost")
        self._uncertain_renewal = None

    def _write(self, new, changes=None, *, claiming=False):
        new = dict(new, revision=self.doc["revision"] + 1)
        candidate = self.store.snapshot("runtime.json", new)
        batch = {self.ref: (self.tip, candidate), **(changes or {})}
        if not claiming and new["state"] == "active":
            self.check()
        try:
            self.store.push(batch, atomic=bool(changes))
        except PushError as exc:
            if exc.code == "atomic_unsupported":
                raise
            try:
                actual, winner = read(self.store, self.ref)
            except Error:
                # An outage cannot extend the last confirmed lease. A missed
                # renewal can be resolved before the next write within it.
                if exc.uncertain and changes:
                    self.lost = True
                elif exc.uncertain and not claiming and new["state"] == "active":
                    self._uncertain_renewal = candidate
                raise
            if actual != candidate:
                if actual != self.tip:
                    self.lost = True
                    if claiming and winner["state"] == "active":
                        raise Error("busy", expires=winner["expires"]) from exc
                    raise Error("lease_lost") from exc
                raise
            # The unique runtime revision proves acceptance of the whole batch.
            # Never send the changes again, even if another writer advanced them.
        self.doc, self.tip = new, candidate

    def tick(self):
        self.check()
        now = self.clock()
        if now < self.renew_at:
            return
        try:
            self._resolve_renewal()
            self._write(dict(self.doc, expires=min(self.deadline, now + self.ttl)))
        except Error:
            self.check()
            # A missed heartbeat leaves the previous confirmed expiry in force.
        self.renew_at = now + self.interval
        self.check()

    def publish(self, changes):
        if not changes:
            return
        if any(not ref.startswith(ISSUES) for ref in changes):
            raise Error("invalid_issue_ref")
        self.check()
        self._resolve_renewal()
        self._write(self.doc, changes)

    def release(self):
        if self.lost or self.doc.get("owner") != self.owner:
            raise Error("lease_lost")
        self._resolve_renewal()
        self._write(dict(state="idle", generation=self.doc["generation"]))
