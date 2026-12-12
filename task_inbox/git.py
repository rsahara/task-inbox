"""Transport boundary. A snapshot is a root commit containing a single document."""

import os
import re
import subprocess
import uuid
from pathlib import Path
from typing import Protocol

from . import Error, decode, encode

MAIN = "refs/heads/main"
ISSUES = "refs/heads/issues/"
RUNTIME = "refs/heads/task-inbox/runtime/"
TAGS = "refs/tags/task-inbox/notify/"
CACHE = "refs/task-inbox/cache/"
Changes = dict[str, tuple[str | None, str | None]]


class Transport(Protocol):
    def fetch(self, refs: list[str]) -> dict[str, str]:
        """Import matching snapshots. Support a trailing wildcard and missing refs."""
        ...

    def documents(self, oids: list[str], filename: str) -> list[dict]:
        """Read imported objects locally in request order."""
        ...

    def snapshot(self, filename: str, data: dict) -> str:
        """Prepare an immutable root commit and return its object ID."""
        ...

    def push(self, changes: Changes, *, atomic: bool) -> None:
        """Compare expected tips at the destination or raise PushError."""
        ...


class PushError(Error):
    def __init__(self, code, confirmed=(), uncertain=()):
        super().__init__(code)
        self.confirmed = set(confirmed)
        self.uncertain = set(uncertain)


def git(repo, *args, data=None, check=True):
    try:
        result = subprocess.run(
            ["git", *args], cwd=repo, input=data, capture_output=True, timeout=45,
            env={**os.environ, "LC_ALL": "C", "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise Error("git_unavailable", operation=args[0]) from exc
    if check and result.returncode:
        raise Error("git_failed", operation=args[0])
    return result


def oid(value):
    if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value):
        raise Error("invalid_oid")
    return value


def source_branch(value):
    """Accept short branch names only. Never interpret a refspec or revision."""
    if (not isinstance(value, str) or value == "HEAD" or value.startswith("refs/")
            or ".." in value or value.endswith(".")
            or any(not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", part)
                   or part.endswith(".lock") for part in value.split("/"))):
        raise Error("invalid_source_branch")
    return value


class Git:
    def __init__(self, repo):
        self.path = Path(repo).resolve()
        self.local = Path(os.fsdecode(git(self.path, "rev-parse", "--absolute-git-dir").stdout.strip()))
        # A push to multiple URLs could commit only part of the publication.
        urls = git(self.path, "remote", "get-url", "--push", "--all", "origin").stdout.splitlines()
        if len(urls) != 1:
            raise Error("multiple_push_destinations")

    def fetch(self, refs):
        return self._fetch(refs, shallow=refs == [MAIN])

    def _fetch(self, refs, *, shallow):
        if not refs:
            return {}
        specs = []
        for ref in refs:
            if shallow:
                # Source branches are always exact, including names under runtime/.
                source_branch(ref.removeprefix("refs/heads/"))
                pattern = ref
            elif not re.fullmatch(r"refs/(?:heads|tags)/[a-zA-Z0-9_/-]+\*?", ref):
                raise Error("invalid_ref")
            else:
                # A wildcard also succeeds on a fresh repo with no runtime branch.
                pattern = ref + "*" if ref.startswith(RUNTIME) and not ref.endswith("*") else ref
            specs.append("+" + pattern + ":" + CACHE + pattern)

        options = ["fetch", "--no-tags", "--prune", "--no-recurse-submodules",
                   "--no-write-fetch-head", "--refmap="]
        if shallow:
            options.append("--depth=1")
        result = git(self.path, *options, "origin", *specs, check=False)
        if result.returncode:
            missing = b"couldn't find remote ref" in result.stderr
            if missing and shallow:
                raise Error("branch_not_found", ref=refs[0])
            if missing and all(r.startswith(ISSUES) and not r.endswith("*") for r in refs):
                current = self.fetch([ISSUES + "*"])
                return {r: current[r] for r in refs if r in current}
            if missing and all(r.startswith(TAGS) for r in refs):
                return {}
            denied = any(msg in result.stderr for msg in
                         (b"Authentication failed", b"Permission denied", b"403"))
            raise Error("access_denied" if denied else "fetch_failed")
        rows = git(self.path, "for-each-ref", "--format=%(refname) %(objectname)",
                   *(CACHE + r.rstrip("*") for r in refs)).stdout
        result = {}
        wanted = set(refs)
        prefixes = tuple(r[:-1] for r in refs if r.endswith("*"))
        for line in rows.decode().splitlines():
            name, value = line.split()
            ref = name.removeprefix(CACHE)
            if ref in wanted or ref.startswith(prefixes):
                result[ref] = oid(value)
        return result

    def documents(self, oids, filename):
        if not oids:
            return []
        requests = "".join(f"{oid(item)}:{filename}\n" for item in oids)
        raw = git(self.path, "cat-file", "--batch", data=requests.encode()).stdout
        docs = []
        pos = 0
        for _ in oids:
            end = raw.index(b"\n", pos)
            header = raw[pos:end].split()
            if len(header) != 3 or header[1] != b"blob":
                raise Error("missing_document", filename=filename)
            pos = end + 1
            size = int(header[2])
            doc = decode(raw[pos:pos + size])
            if not isinstance(doc, dict):
                raise Error("invalid_document", filename=filename)
            docs.append(doc)
            pos += size + 1
        return docs

    def snapshot(self, filename, data):
        blob = git(self.path, "hash-object", "-w", "--stdin", data=encode(data)).stdout.strip()
        entry = b"100644 blob " + blob + b"\t" + filename.encode() + b"\n"
        tree = git(self.path, "mktree", data=entry).stdout.strip()
        # Unique candidates prevent an independent write being reported as up-to-date.
        message = f"Publish {filename} {uuid.uuid4().hex}"
        result = git(self.path, "commit-tree", tree, "-m", message)
        return oid(result.stdout.decode().strip())

    def push(self, changes, *, atomic):
        if not changes:
            return
        args = ["push", "--porcelain", "--no-follow-tags"]
        if atomic:
            args.append("--atomic")
        specs = []
        for ref, (old, new) in changes.items():
            if not ref.startswith((RUNTIME, ISSUES, TAGS)) or not re.fullmatch(
                    r"refs/(?:heads|tags)/[a-z0-9_/-]+", ref):
                raise Error("invalid_ref")
            if old == new:
                raise Error("unchanged_ref")
            args.append(f"--force-with-lease={ref}:{oid(old) if old else ''}")
            specs.append(f"{oid(new) if new else ''}:{ref}")
        try:
            result = git(self.path, *args, "origin", *specs, check=False)
        except Error as exc:
            raise PushError("push_unknown", uncertain=changes) from exc
        if result.returncode == 0:
            return
        if b"does not support --atomic" in result.stderr:
            raise PushError("atomic_unsupported")
        accepted, rejected = set(), set()
        for row in result.stdout.decode(errors="replace").splitlines():
            fields = row.split("\t")
            if len(fields) < 3:
                continue
            ref = fields[1].partition(":")[2]
            if ref in changes:
                if fields[0] == "!":
                    rejected.add(ref)
                elif fields[0] in ("+", "-", "*", " ", "="):
                    accepted.add(ref)
        if atomic and rejected:
            accepted, rejected = set(), set(changes)
        unknown = set(changes) - accepted - rejected
        if accepted == set(changes):
            return
        code = "push_unknown" if unknown else "push_rejected"
        if b"stale info" in result.stdout or b"cannot lock ref" in result.stderr:
            code = "conflict"
        elif any(msg in result.stderr for msg in
                 (b"Authentication failed", b"Permission denied", b"403")):
            code = "access_denied"
        raise PushError(code, accepted, unknown)

    def checkout(self, branch="main"):
        if git(self.path, "status", "--porcelain", "--untracked-files=normal").stdout:
            raise Error("dirty_source")
        ref = "refs/heads/" + source_branch(branch)
        sha = self._fetch([ref], shallow=True)[ref]
        git(self.path, "checkout", "-q", "--detach", sha)
        return sha
