"""Command-line interface for an external caller and for supervised workers."""

import argparse
import fcntl
import os
import signal
import sys

from . import Error, __version__, decode, encode, identifier
from .git import Git
from .issues import Inbox
from .run import consume_tag, notify
from .runner import execute
from .session import operate, send, write


def arguments(argv):
    parser = argparse.ArgumentParser(prog="task-inbox")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--repo", default=".", help="issue repo clone (default: current directory)")
    commands = parser.add_subparsers(dest="command", required=True)
    issue = commands.add_parser("issue").add_subparsers(dest="verb", required=True)
    for name in ("list", "get", "discard"):
        sub = issue.add_parser(name)
        if name != "list":
            sub.add_argument("keys", nargs="+" if name == "get" else "*")
        if name != "discard":
            sub.add_argument("--refresh", action="store_true")
    for name in ("create", "update"):
        sub = issue.add_parser(name)
        if name == "create":
            sub.add_argument("title")
        else:
            sub.add_argument("key")
            sub.add_argument("--title")
        sub.add_argument("--state")
        sub.add_argument("--data", help="JSON object replacing task data, or - to read from stdin")
        sub.add_argument("--assignee", help="repo/task or - to clear")
    issue.add_parser("close").add_argument("key")
    issue.add_parser("push")
    commands.add_parser("notify").add_argument("entry")
    start = commands.add_parser("run").add_subparsers(dest="verb", required=True).add_parser("start")
    start.add_argument("entry", nargs="?")
    start.add_argument("--source", action="append", default=[], metavar="NAME=CLONE")
    start.add_argument("--params", default="{}")
    start.add_argument("--timeout-minutes", type=int)
    start.add_argument("--notification", nargs=2, metavar=("TAG_NAME", "OID"))
    queue = commands.add_parser("queue")
    queue.add_argument("task")
    queue.add_argument("--params", default="{}")
    return parser.parse_args(argv)


def reference(value):
    parts = value.split("/")
    if len(parts) != 2:
        raise Error("invalid_task_reference")
    return {"task_repo": identifier(parts[0]), "task_id": identifier(parts[1])}


def issue_request(args):
    request = {"verb": args.verb}
    for name in ("key", "keys", "refresh"):
        if hasattr(args, name):
            request[name] = getattr(args, name)
    if args.verb in ("create", "update"):
        fields = {}
        for name in ("title", "state"):
            if getattr(args, name) is not None:
                fields[name] = getattr(args, name)
        if args.data == "-":
            data = decode(sys.stdin.buffer.read())
            if not isinstance(data, dict):
                raise Error("invalid_issue")
            fields["data"] = data
        elif args.data is not None:
            fields["data"] = decode(args.data)
        if args.assignee is not None:
            fields["assignee"] = None if args.assignee == "-" else reference(args.assignee)
        request["fields"] = fields
    return request


def external(store, request):
    directory = store.local / "task-inbox"
    directory.mkdir(mode=0o700, exist_ok=True)
    path = directory / "issues.json"
    with (directory / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = decode(path.read_bytes()) if path.exists() else {}
        inbox = Inbox(store, state=data)
        try:
            return operate(inbox, request)
        finally:
            # Persist partial success even when the command returns an error.
            write(path, inbox.state)


def dispatch(args):
    session = os.environ.get("TASK_INBOX_SESSION")
    if args.command == "queue":
        if not session:
            raise Error("no_run")
        task = reference(args.task) if "/" in args.task else args.task
        return send(session, dict(verb="queue", task=task, params=decode(args.params)))
    if args.command == "issue":
        request = issue_request(args)
        if session:
            if args.repo != ".":
                raise Error("wrong_issue_repo")
            return send(session, request)
        return external(Git(args.repo), request)
    if session:
        raise Error("external_only")
    store = Git(args.repo)
    if args.command == "notify":
        return {"tag": notify(store, args.entry)}
    sources = {}
    for value in args.source:
        name, _, path = value.partition("=")
        if not path or name in sources:
            raise Error("invalid_source")
        sources[identifier(name)] = path
    entry = args.entry
    if args.notification:
        if entry is not None:
            raise Error("ambiguous_entry")
        entry, warning = consume_tag(store, *args.notification)
        if warning:
            print("Notification cleanup failed:", warning, file=sys.stderr)
    if not entry:
        raise Error("missing_entry")
    return execute(store, entry, decode(args.params), sources, minutes=args.timeout_minutes)


def main(argv=None):
    def interrupted(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    try:
        result = dispatch(arguments(argv))
        sys.stdout.buffer.write(encode(result))
        return 0
    except Error as exc:
        sys.stderr.buffer.write(encode(exc.result()))
        return 3 if exc.code == "busy" else 1
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError):
        sys.stderr.buffer.write(encode({"error": "local_io_or_data_error"}))
        return 1
