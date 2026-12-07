"""Single-ref transactions, immutable Git objects, and durable push reconciliation."""
from bisect import bisect_left
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import fcntl
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path, PurePosixPath
import re
import tempfile
import time
import uuid

from . import git_support

git = git_support.git
GitFailure = git_support.GitFailure
CONTROL = ".task-system"
_LEGACY_IDENTITY_BYTES = {0xDC00 + byte: byte for byte in range(0x80, 0x100)}
_heartbeat_read_retry = ContextVar("heartbeat_read_retry", default=None)


@contextmanager
def heartbeat_reads():
    """Allow one extra read across all stores used by this heartbeat."""
    token = _heartbeat_read_retry.set(True)
    try:
        yield
    finally:
        _heartbeat_read_retry.reset(token)


def _read_remote(read, *args):
    try:
        return read(*args)
    except GitFailure as error:
        diagnostic = error.diagnostic
        # Outside heartbeat, retry only a timed-out object fetch. Inside a
        # heartbeat all reads continue to share the original single retry.
        budget = _heartbeat_read_retry.get()
        operation, category = diagnostic.get("operation"), diagnostic.get("category")
        if diagnostic.get("signal") is not None or (category == "timeout" and not diagnostic.get("group_stopped")):
            raise
        if budget is None:
            if (operation, category) != ("fetch", "timeout"):
                raise
        elif budget and operation in ("fetch", "ls-remote") and category in ("timeout", "unknown"):
            _heartbeat_read_retry.set(False)
        else:
            raise
        time.sleep(0.25)
        return read(*args)


class TaskError(RuntimeError):
    pass


class SupersededRenewal(TaskError):
    """An immutable renewal can no longer win its original parent CAS."""


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def reservation_id(operation_id):
    return digest(dict(kind='operation-reservation', operation_id=operation_id))


def identity(value, label="identifier"):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,95}", value):
        raise TaskError(label + " must contain 1-96 lowercase letters, digits, hyphens or underscores")
    return value


def safe_path(value):
    path = PurePosixPath(value)
    if (not value or path.is_absolute() or str(path) != value or
            any(p in (".", "..", ".git") for p in path.parts) or
            any(ord(c) < 32 for c in value) or "\\" in value):
        raise TaskError("Invalid repository-relative path")
    return value


def refs_overlap(left, right):
    return left == right or left.startswith(right + "/") or right.startswith(left + "/")


def _tree_entries(repo, tree, *, recursive=False):
    if not tree:
        return {}
    options = ("-r", "-z") if recursive else ("-z",)
    raw = git(repo, "ls-tree", *options, tree, binary=True)
    entries = {}
    for row in raw.split(b"\0"):
        if row:
            header, path = row.split(b"\t", 1)
            mode, kind, oid = header.decode().split()
            entries[path.decode()] = (mode, kind, oid)
    return entries


def _affected_entries(repo, tree, paths):
    """Read the existing leaves needed for change and collision checks."""
    if not tree or not paths:
        return {}
    groups = {}
    for path in paths:
        head, _, tail = path.partition("/")
        groups.setdefault(head, []).append(tail)
    existing = _tree_entries(repo, tree)
    affected = {}
    for name, tails in groups.items():
        entry = existing.get(name)
        if entry is None:
            continue
        _, kind, oid = entry
        if kind != "tree":
            affected[name] = entry
            continue
        # If the directory itself is changed, check every leaf it may lose.
        children = (_tree_entries(repo, oid, recursive=True) if "" in tails else
                    _affected_entries(repo, oid, tails))
        affected.update((name + "/" + path, leaf) for path, leaf in children.items())
    return affected


def _planned_changes(existing, changes):
    """Resolve explicit deletions before checking file/directory replacements."""
    paths = sorted(existing)

    def descendants(path):
        prefix = path + "/"
        for i in range(bisect_left(paths, prefix), len(paths)):
            name = paths[i]
            if not name.startswith(prefix):
                break
            yield name

    deleted = set()
    for path, value in changes.items():
        if value is None:
            deleted.update(descendants(path))
            if path in existing:
                deleted.add(path)

    for path, value in changes.items():
        parent = path.rpartition("/")[0]
        while parent:
            if parent in changes:
                if value is not None and changes[parent] is not None:
                    raise TaskError("File/directory collision")
            elif parent in existing and parent not in deleted:
                raise TaskError("Parent path is not a directory")
            parent = parent.rpartition("/")[0]
        if value is not None and any(name not in deleted for name in descendants(path)):
            raise TaskError("Replacing a directory would discard undeleted files")
    return deleted, {path: value for path, value in changes.items() if value is not None}


def _import_path(path):
    # safe_path excludes newlines and backslashes. Escape quotes inside
    # the fast-import path record.
    return b'"' + path.encode().replace(b'"', b'\\"') + b'"'


def _tree_delta(repo, parent, candidate):
    revisions = (parent, candidate) if parent else ("--root", candidate)
    raw = git(repo, "diff-tree", "--raw", "-r", "-z", "--no-commit-id", "--no-renames",
              "--no-ext-diff", "--no-abbrev", "--no-relative", "--ignore-submodules=none",
              *revisions, binary=True, strip=False)
    rows = iter(raw.split(b"\0")[:-1])
    changes = {}
    for header, path in zip(rows, rows, strict=True):
        _, mode, _, oid, status = header.decode().split()
        changes[path.decode()] = None if status == "D" else (mode, oid)
    return changes


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, tmp = tempfile.mkstemp(prefix=".pending-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encode(value)); stream.flush(); os.fsync(stream.fileno())
        os.replace(tmp, path)
        with directory_fd(path.parent) as descriptor:
            os.fsync(descriptor)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


@contextmanager
def directory_fd(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        yield fd
    finally:
        os.close(fd)


@contextmanager
def local_lock(path, timeout=10, *, shared=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open("a") as stream:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(stream, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TaskError("Local operation is busy; retry with the same operation ID")
                time.sleep(0.02)
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


class Snapshot:
    def __init__(self, store, commit):
        self.store, self.commit = store, commit
        self.entries = _tree_entries(store.repo, commit, recursive=True)

    def _metadata_oid(self, path):
        item = self.entries.get(path)
        if item is None:
            return None
        if item[0] not in ("100644", "100755") or item[1] != "blob":
            raise TaskError("Metadata must be a regular file")
        return item[2]

    def read(self, path, default=None):
        oid = self._metadata_oid(path)
        return default if oid is None else git(self.store.repo, "cat-file", "blob", oid, binary=True, strip=False)

    def json(self, path, default=None):
        data = self.read(path)
        return default if data is None else json.loads(data)

    def read_batch(self, paths):
        """Read existing file bytes from this tree in one Git call."""
        objects = {}
        for path in paths:
            oid = self._metadata_oid(path)
            if oid is not None:
                objects[path] = oid
        if not objects:
            return {}

        oids = list(dict.fromkeys(objects.values()))
        try:
            output = git(self.store.repo, "cat-file", "--batch", input="\n".join(oids) + "\n",
                         binary=True, strip=False)
        except GitFailure as error:
            if not error.diagnostic.get("timeout"):
                raise
            # A shared deadline can expire even when each file fits the Git timeout.
            return {path: self.read(path) for path in objects}
        stream = BytesIO(output)
        blobs = {}
        for oid in oids:
            header = stream.readline().split()
            if len(header) != 3 or header[:2] != [oid.encode("ascii"), b"blob"] or not header[2].isdigit():
                raise TaskError("Git did not return the requested metadata blob")
            size = int(header[2])
            data = stream.read(size)
            if len(data) != size or stream.read(1) != b"\n":
                raise TaskError("Incomplete Git metadata blob")
            blobs[oid] = data
        if stream.read(1):
            raise TaskError("Unexpected output from Git metadata read")
        return {path: blobs[oid] for path, oid in objects.items()}

    def metadata_snapshot(self, path, *, since=None):
        """Read retired runtime metadata from the append-only authority history."""
        since = since or self.store.issued_receipts.get(path)
        if (path in self.entries or not self.commit or self.commit == since
                or self.json(CONTROL + '/config.json', {}).get('schema_version', 0) < 6):
            return self
        safe_path(path)
        self.store.require_history()
        if not hasattr(self, '_metadata_snapshots'):
            self._metadata_snapshots = {}
        key = (path, since)
        if key not in self._metadata_snapshots:
            # A merge's first parent can hold a stale running record. Read the
            # original retirement commit, including those on merged branches.
            changed = git(self.store.repo, 'log', '--full-history', '--no-merges',
                          '--no-patch', '--diff-filter=D', '-1', '--format=%H',
                          self.commit, *(['^' + since] if since else []), '--', ':(literal)' + path)
            parents = git(self.store.repo, 'rev-list', '--parents', '-n', '1', changed).split() if changed else []
            previous = Snapshot(self.store, parents[1]) if len(parents) > 1 else self
            self._metadata_snapshots[key] = previous
        return self._metadata_snapshots[key]

    def metadata(self, path, default=None):
        return self.metadata_snapshot(path).json(path, default)

    def introduced_at(self, path):
        """Find the original publication even after its receipt was retired."""
        self.store.require_history()
        since = self.store.issued_receipts.get(path)
        args = ("log", "--full-history", "--no-merges", "-1", "--diff-filter=A", "--format=%H", self.commit)
        literal = ":(literal)" + safe_path(path)
        commit = git(self.store.repo, *args, "^" + since, "--", literal) if since else None
        if not commit:
            commit = git(self.store.repo, *args, "--", literal)
        if not commit:
            raise TaskError("Cannot locate the original operation receipt")
        return commit

    def content_hash(self, prefix):
        return digest({p: v for p, v in self.entries.items() if p.startswith(prefix)})


class Store:
    def __init__(self, repo, remote="origin", branch="main", *, transport_adapter=None):
        self.repo = Path(repo).resolve()
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", remote):
            raise TaskError("remote must be a configured remote name")
        self.remote, self.ref = remote, "refs/heads/" + branch
        git(self.repo, "check-ref-format", self.ref)
        common = Path(git(self.repo, "rev-parse", "--git-common-dir"))
        self.common = (self.repo / common).resolve()
        key = hashlib.sha256((remote + "\0" + self.ref).encode()).hexdigest()[:24]
        self.local = self.common / "task-runtime-v2" / key
        self.local.mkdir(parents=True, exist_ok=True, mode=0o700)
        from .transport import create
        self.transport = create(self.repo, remote, self.ref, transport_adapter)
        self.ref_prefix = "task-runtime"
        self._transport_checked = None
        self.issued_ids = {}
        self.issued_receipts = {}

    def new_id(self, commit=None, prefix='', *, operation_prefix=''):
        """Mint an ID after a fixed authority revision."""
        if commit is None:
            commit = self.remote_tip(self.ref)
        salted = digest([commit, uuid.uuid4().hex])[:32]
        value = identity(prefix + uuid.UUID(hex=salted, version=4).hex)
        if commit:
            self.remember_allocation(value, commit, operation_prefix=operation_prefix)
        return value

    def remember_allocation(self, value, commit, *, operation_prefix=None):
        """Restore the issuance bound saved with an allocator-generated ID."""
        if not isinstance(commit, str) or not re.fullmatch(r'(?:[0-9a-f]{40}|[0-9a-f]{64})', commit):
            raise TaskError('Invalid allocation commit')
        self.issued_ids[identity(value)] = commit
        if operation_prefix is not None:
            self.bind_new_operation(operation_prefix + value, commit)

    def bind_new_operation(self, operation_id, commit):
        """A receipt for an operation derived from a new ID cannot predate issuance."""
        for key in (identity(operation_id), reservation_id(operation_id)):
            self.issued_receipts[f'{CONTROL}/operations/{key}.json'] = commit

    @contextmanager
    def lock(self, path, timeout=10):
        # A fixed shared gate prevents unlinking lock files while a process
        # holds or waits on their old inode. Maintenance takes it exclusively.
        with local_lock(self.local / ".locks.lock", timeout, shared=True):
            with local_lock(path, timeout):
                yield

    def remote_tip(self, ref):
        return _read_remote(self.transport.read_ref, ref)

    def list_refs(self, prefixes):
        return _read_remote(self.transport.list_refs, prefixes)

    def fetch(self, ref=None, missing=False):
        return _read_remote(self.transport.fetch, ref or self.ref, missing)

    def preflight(self):
        """Read-only capability declaration + ref/object-read checks, not an ACL certification."""
        from .transport import CAPABILITIES
        tip = _read_remote(self.transport.preflight_fetch, self.ref)
        if tip:
            snapshot = Snapshot(self, tip)
            config = snapshot.json(CONTROL + "/config.json")
            if config:
                self.validate_config(config)
        scope = {"authority_ref": self.ref, "run_ref_namespace": "refs/heads/" + self.ref_prefix,
                 "archive_ref_namespace": "refs/tags/task-runs"}
        capabilities = self.transport.capabilities(scope)
        missing = [name for name in CAPABILITIES if capabilities.get(name) is not True]
        return {"transport": self.transport.name, "capabilities": capabilities,
                "scope": scope, "missing_capabilities": missing, "supported": not missing,
                "read_check": "verified", "write_check": "declared_not_probed",
                "needs_attention": bool(missing)}

    def require_transport(self):
        from .transport import TransportError
        if self._transport_checked != self.ref_prefix:
            result = self.preflight()
            if not result["supported"]:
                raise TransportError("unsupported_transport", "preflight", missing=result["missing_capabilities"])
            self._transport_checked = self.ref_prefix

    def snapshot(self):
        snapshot = Snapshot(self, self.fetch())
        self.validate_config(snapshot.json(CONTROL + "/config.json"))
        return snapshot

    def validate_config(self, config):
        if (not config or config.get("schema_version") not in (2, 3, 4, 5, 6, 7, 8, 9, 10, 11) or config.get("authority_ref") != self.ref or
                (config.get('schema_version', 0) >= 7 and config.get('workspace_provenance_protocol') != 1) or
                (config.get("schema_version") in (3, 4) and config.get("lease_protocol") != 1) or
                (config.get("schema_version") == 4 and config.get("generation_timeout_protocol") != 1)):
            raise TaskError("This branch is not initialized as the execution authority")
        from . import layout
        layout.settings(config)
        prefix = config.get("ref_prefix")
        if not isinstance(prefix, str) or not prefix:
            raise TaskError("Invalid run ref namespace")
        run_namespace = "refs/heads/" + prefix
        git(self.repo, "check-ref-format", run_namespace)
        if refs_overlap(self.ref, run_namespace):
            raise TaskError("Execution authority overlaps the reserved run ref namespace")
        self.ref_prefix = prefix
        if config['schema_version'] >= 6:
            self.require_history()

    def require_history(self):
        if not getattr(self, '_history_checked', False):
            if git(self.repo, 'rev-parse', '--is-shallow-repository') != 'false':
                raise TaskError('Complete authority history is required to reconcile retired runtime metadata')
            self._history_checked = True

    def blob(self, content):
        return ("100644", "blob", git(self.repo, "hash-object", "-w", "--stdin", input=content))

    def commit(self, parent, changes, message, *, previous=None, base_entries=None):
        """Create a candidate from the parent tree and the intended path changes."""
        changes = {safe_path(path): value for path, value in changes.items()}
        oid_pattern = r"[0-9a-f]{40}|[0-9a-f]{64}"
        if parent and not re.fullmatch(oid_pattern, parent):
            parent = git(self.repo, "rev-parse", "--verify", "--end-of-options", parent + "^{commit}")
        if previous is not None and (not parent or not re.fullmatch(oid_pattern, previous)):
            raise TaskError("Invalid previous snapshot commit")

        existing = _affected_entries(self.repo, parent, changes) if base_entries is None else base_entries
        deleted, added = _planned_changes(existing, changes)
        expected = dict.fromkeys(deleted)
        # Delete the explicitly named subtree in one command even if it
        # contains many leaves. The validation below still checks each leaf.
        files = [b"D " + _import_path(path) + b"\n" for path, value in changes.items() if value is None]
        objects = set()
        modes = {"100644": "blob", "100755": "blob", "120000": "blob", "160000": "commit"}
        for path, value in added.items():
            if isinstance(value, bytes):
                mode, kind, oid = self.blob(value)
            else:
                mode, kind, oid = value
                if modes.get(mode) != kind or not re.fullmatch(oid_pattern, oid):
                    raise TaskError("Invalid staged Git object")
                objects.add((oid, kind))
            files.append(f"M {mode} {oid} ".encode() + _import_path(path) + b"\n")
            if (mode, kind, oid) == existing.get(path):
                expected.pop(path, None)
            else:
                expected[path] = (mode, oid)
        if objects:
            checks = sorted(objects)
            types = git(self.repo, "cat-file", "--batch-check=%(objecttype)",
                        input="".join(oid + "\n" for oid, _ in checks)).splitlines()
            for (oid, kind), actual in zip(checks, types, strict=True):
                if actual != kind and not (kind == "commit" and actual == oid + " missing"):
                    raise TaskError("Staged Git object is missing or has the wrong type")

        encoding = git(self.repo, "config", "--null", "--default", "UTF-8", "--get",
                       "i18n.commitEncoding", binary=True, strip=False).removesuffix(b"\0")
        if b"\n" in encoding:
            raise TaskError("Invalid Git commit encoding")
        utf8 = encoding.lower() in (b"utf-8", b"utf8")
        message = (message + "\n").encode()
        stream = [b"commit refs/worktree/task-inbox\nmark :1\n"]
        for role in ("author", "committer"):
            value = git(self.repo, "var", f"GIT_{role.upper()}_IDENT", binary=True, strip=False)
            if utf8:
                # Match Git's UTF-8 commit writer for legacy identity bytes.
                value = value.decode("utf-8", "surrogateescape").translate(_LEGACY_IDENTITY_BYTES).encode()
            stream.append(role.encode() + b" " + value)
        if not utf8:
            stream.append(b"encoding " + encoding + b"\n")
        stream += [f"data {len(message)}\n".encode(), message, b"\n"]
        if parent:
            stream.append(f"from {parent}\n".encode())
        if previous:
            stream.append(f"merge {previous}\n".encode())
        stream += files + [b"\nget-mark :1\ndone\n"]

        with tempfile.TemporaryDirectory(dir=self.local, prefix="commit-") as directory:
            private = Path(directory)
            # The candidate ref is private. Share the repository's object
            # database without moving a caller's refs or staging its tree.
            (private / "HEAD").write_text("ref: refs/worktree/task-inbox\n")
            (private / "reftable").mkdir()
            candidate = git(self.repo, f"--git-dir={private}", "-c", "core.hooksPath=/dev/null",
                            "-c", "maintenance.auto=false", "-c", "gc.auto=0", "fast-import",
                            "--quiet", "--done", "--date-format=raw-permissive", input=b"".join(stream),
                            env=dict(os.environ, GIT_COMMON_DIR=str(self.common)))
        if not re.fullmatch(oid_pattern, candidate) or _tree_delta(self.repo, parent, candidate) != expected:
            raise TaskError("Candidate Git tree does not match the requested changes")
        return candidate

    def contains(self, head, commit):
        if not head:
            return False
        try:
            return git(self.repo, "merge-base", "--is-ancestor", commit, head, predicate=True)
        except GitFailure as error:
            # A successful push can leave only a local candidate, later pruned.
            # Distinguish that case from a missing authority or a Git failure.
            if error.diagnostic.get("exit_code") == 128 and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit):
                types = git(self.repo, "cat-file", "--batch-check=%(objecttype)", input=f"{head}\n{commit}\n")
                if types.splitlines() == ["commit", commit + " missing"]:
                    return False
            raise

    def push(self, ref, candidate, expected, *, guard=None):
        self.require_transport()
        if ref == self.ref and not candidate:
            raise TaskError("Deleting the execution authority branch is not permitted")
        if candidate and expected and not self.contains(candidate, expected):
            raise TaskError("History replacement is not permitted")
        if guard is not None:
            return self.transport.push(ref, candidate, expected, guard=guard)
        return self.transport.push(ref, candidate, expected)

    def transact(self, operation_id, request, apply, *, initialize=False, attempt_ref=None, retry_unconfirmed=False,
                 accept_push=False, include_commit=False, with_snapshot=False, retain_result=None):
        from . import leases
        from .transport import TransportError
        identity(operation_id, "operation ID")
        receipt_path = f"{CONTROL}/operations/{operation_id}.json"
        reservation_path = f"{CONTROL}/operations/{reservation_id(operation_id)}.json"
        journal = self.local / "operations" / (operation_id + ".json")
        retention_ref = "refs/task-runtime-pending/" + self.local.name + "/" + operation_id
        fingerprint = digest(request)
        def confirmed_result(state, receipt, commit, observed, *, receipt_observed=True):
            state.update(done=True, receipt=receipt)
            try:
                atomic_json(journal, state)
                git(self.repo, "update-ref", "-d", retention_ref)
            except (GitFailure, OSError):
                if not accept_push:
                    raise
                # A later call can reconcile the receipt and clear any pin.
            self.issued_ids.pop(operation_id, None)
            self.issued_receipts.pop(receipt_path, None)
            self.issued_receipts.pop(reservation_path, None)
            result = dict(receipt["result"], operation_id=operation_id, committed=True)
            if include_commit:
                result["authority_commit"] = commit
            return (result, observed, receipt_observed) if with_snapshot else result

        with self.lock(journal.with_suffix(".lock")):
            state = json.loads(journal.read_text()) if journal.exists() else {"request_hash": fingerprint}
            if state["request_hash"] != fingerprint:
                raise TaskError("Operation ID was already used for another request")
            for attempt in range(8):
                tip = self.fetch(missing=initialize)
                snapshot = Snapshot(self, tip)
                if not initialize:
                    self.validate_config(snapshot.json(CONTROL + "/config.json"))
                receipt = snapshot.metadata(receipt_path)
                if receipt:
                    if receipt["request_hash"] != fingerprint:
                        raise TaskError("Operation ID was already used for another request")
                    return confirmed_result(state, receipt, snapshot.introduced_at(receipt_path) if include_commit else tip, snapshot)
                # Multi-ref operations reserve their public identity before
                # writing a candidate elsewhere. Every authority mutation must
                # honor that binding, including after receipt retirement/GC.
                reservation = snapshot.metadata(reservation_path)
                if reservation:
                    bound = reservation.get('result', {})
                    if bound.get('reserved_operation') != operation_id or bound.get('request_hash') != fingerprint:
                        raise TaskError('Operation ID was already used for another request')
                self.require_transport()
                pending = state.get("pending")
                if pending and state.get("done"):
                    # A successful reply with no remote receipt can be retried
                    # even after local Git has collected the unpinned candidate.
                    kind = git(self.repo, "cat-file", "--batch-check=%(objecttype)", input=pending["candidate"] + "\n")
                    if kind != "commit":
                        state.pop("pending")
                        pending = None
                if attempt_ref:
                    # A create-only remote ref binds the original renewal
                    # across lost workspaces. It grants no execution authority.
                    frozen = self.fetch(attempt_ref, missing=True)
                    if frozen:
                        saved = Snapshot(self, frozen).json(receipt_path)
                        parents = git(self.repo, "rev-list", "--parents", "-n", "1", frozen).split()[1:]
                        if not saved or saved.get("request_hash") != fingerprint or len(parents) != 1:
                            raise TaskError("Frozen renewal identity differs from this request")
                        pending = {"expected": parents[0], "candidate": frozen}
                        state["pending"] = pending
                if pending and tip != pending["expected"]:
                    advanced = tip and (pending["expected"] is None or
                                        self.contains(tip, pending["expected"]))
                    if not advanced or self.contains(tip, pending["candidate"]):
                        raise TaskError("Push outcome is unknown; retain operation " + operation_id)
                    # On append-only authority history, no receipt/candidate
                    # after an advance proves this candidate was not applied.
                    # Its old lease also fences any delayed push. Revalidate
                    # the same request against the observed snapshot.
                    if attempt_ref:
                        raise SupersededRenewal("Frozen renewal was superseded; check ownership before using a new operation ID")
                    state.pop("pending")
                    atomic_json(journal, state)
                    git(self.repo, "update-ref", "-d", retention_ref)
                    pending = None
                if pending:
                    candidate = pending["candidate"]
                    receipt = Snapshot(self, candidate).json(receipt_path)
                    if not receipt or receipt.get("request_hash") != fingerprint:
                        raise TaskError("Pending candidate differs from the original request")
                    guard = pending.get("guard")
                    git(self.repo, "update-ref", retention_ref, candidate)
                else:
                    if retain_result and "retained_result" in state:
                        guard, changes, result = None, {}, state["retained_result"]
                    else:
                        guard = leases.guard(self, snapshot, request)
                        snapshot.lease_guard = guard
                        changes, result = apply(snapshot)
                        if retain_result and not changes and retain_result(result):
                            state["retained_result"] = result
                            # A receipt-only choice changes no run or lease.
                            # The chosen run's finish checks its own authority.
                            guard = None
                    if guard and guard["sample"]:
                        changes[leases.clock_path(guard["policy"])] = encode({
                            key: guard["sample"][key] for key in ("clock_id", "lower_ms", "upper_ms")})
                    receipt = {"schema_version": 2, "operation_id": operation_id,
                               "request_hash": fingerprint, "result": result, "created_at": now()}
                    if request.get('kind', '').startswith('run-'):
                        owner = result if "retained_result" in state else request
                        if owner.get('task_id') and owner.get('run_id'):
                            receipt['scope'] = {key: owner[key] for key in ('task_id', 'run_id')}
                    changes[receipt_path] = encode(receipt)
                    candidate = self.commit(tip, changes, "Task operation " + request["kind"] + " " + operation_id,
                                            base_entries=snapshot.entries)
                    # A journal SHA alone does not keep objects alive through
                    # GC. Pin the exact candidate before journaling or pushing.
                    git(self.repo, "update-ref", retention_ref, candidate)
                    if attempt_ref:
                        try:
                            self.push(attempt_ref, candidate, None)
                        except (GitFailure, TransportError):
                            pass
                        frozen = self.fetch(attempt_ref, missing=True)
                        if not frozen:
                            raise TaskError("Renewal reservation is unknown; retry the same operation ID")
                        if frozen != candidate:
                            continue
                    state["pending"] = {"expected": tip, "candidate": candidate}
                    if guard:
                        state["pending"]["guard"] = guard
                    atomic_json(journal, state)
                try:
                    if guard and not guard.get("client_time_only"):
                        self.push(self.ref, candidate, tip, guard=guard)
                    else:
                        self.push(self.ref, candidate, tip)
                except (GitFailure, TransportError) as error:
                    if isinstance(error, TransportError) and error.code == "lease_guard_rejected":
                        # Contract: this proof is permanently unusable, and this
                        # exact candidate was not accepted. Never refresh a proof
                        # for an unconfirmed candidate behind the caller's back.
                        state.pop("pending", None)
                        atomic_json(journal, state)
                        git(self.repo, "update-ref", "-d", retention_ref)
                        raise
                    if error.definite_rejection and not pending and not attempt_ref:
                        state.pop("pending", None)
                        atomic_json(journal, state)
                        git(self.repo, "update-ref", "-d", retention_ref)
                        time.sleep(min(0.02 * (attempt + 1), 0.15))
                        continue
                    # Readback resolves a successful request with a lost reply.
                    remote = Snapshot(self, self.fetch())
                    found = remote.metadata(receipt_path)
                    if found and found["request_hash"] == fingerprint and self.contains(remote.commit, candidate):
                        return confirmed_result(state, found, candidate, remote)
                    if (attempt_ref and remote.commit != tip and self.contains(remote.commit, tip) and
                            not self.contains(remote.commit, candidate)):
                        raise SupersededRenewal("Frozen renewal was superseded; check ownership before using a new operation ID") from None
                    if (retry_unconfirmed and not guard and not attempt_ref and not found and attempt < 7
                            and tip and self.contains(remote.commit, tip)
                            and not self.contains(remote.commit, candidate)):
                        # Re-enter receipt lookup with the original journal and conditional push.
                        time.sleep(min(0.02 * (attempt + 1), 0.15))
                        continue
                    raise TaskError("Push outcome is unknown; retry operation " + operation_id) from None
                if accept_push:
                    # Return the same JSON types as a later receipt replay.
                    return confirmed_result(state, json.loads(encode(receipt)), candidate, snapshot, receipt_observed=False)
                # Some callers use this result as a grant to launch a process,
                # perform an external action, or delete the only recovery ref.
                # Establish their durable receipt before handing out that right.
                confirmed = Snapshot(self, self.fetch())
                found = confirmed.metadata(receipt_path)
                if (not found and attempt < 7 and (tip is None or self.contains(confirmed.commit, tip))
                        and not self.contains(confirmed.commit, candidate)):
                    time.sleep(min(0.02 * (attempt + 1), 0.15))
                    continue
                if not found or found["request_hash"] != fingerprint or not self.contains(confirmed.commit, candidate):
                    raise TaskError("Publication readback failed; retain operation " + operation_id)
                return confirmed_result(state, found, candidate, confirmed)
            raise TaskError("Concurrent updates exceeded retry limit; retry operation " + operation_id)
