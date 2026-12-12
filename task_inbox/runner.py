"""Execute trusted task definitions with one supervisor for the full run."""

import os
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from . import Error, identifier
from .git import Git
from .run import Run, configuration, entry_target
from .session import service, write


def worker_cli(directory):
    """Re-enter this exact package from a worker, even for a read-only zipapp."""
    root = Path(__file__).resolve().parents[1]
    # Use the supervisor's interpreter and import root. Worker cwd and PATH
    # may contain an unrelated package, or a different task-inbox release.
    program = ("import sys; sys.path.insert(0, sys.argv.pop(1)); "
               "from task_inbox.cli import main; raise SystemExit(main())")
    command = shlex.join([sys.executable, "-I", "-B", "-c", program, str(root)])
    launcher = directory / "task-inbox"
    launcher.write_text(f'#!/bin/sh\nexec {command} "$@"\n', encoding="utf-8")
    launcher.chmod(0o700)
    return str(launcher)


def definitions(source, branch="main"):
    # Preserve the zero-argument contract for existing main-only adapters.
    sha = source.checkout() if branch == "main" else source.checkout(branch=branch)
    tasks, = source.documents([sha], "tasks.json")
    for key, spec in tasks.items():
        identifier(key)
        if (not isinstance(spec, dict) or type(spec.get("priority", 100)) is not int
                or not isinstance(spec.get("command"), list) or not spec["command"]
                or not all(isinstance(arg, str) for arg in spec["command"])):
            raise Error("invalid_task", task=key)
    return sha, tasks


def stop_group(proc):
    # Terminate helpers left in the worker's process group too.
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=1)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=3)


def worker(run, source, sha, command):
    with tempfile.TemporaryDirectory(prefix="task-inbox-") as temp:
        directory = Path(temp)
        payload = directory / "input.json"
        write(payload, dict(entry_id=run.lease.entry, run_id=run.lease.owner,
                            issue_repo=run.issue_repo, task_repo=run.task_repo,
                            task_id=run.current.task_id, source_branch=run.source_branch,
                            source_sha=sha,
                            batches=run.current.batches))
        env = dict(os.environ, TASK_INBOX_SESSION=temp, TASK_INBOX_INPUT=str(payload),
                   TASK_INBOX=worker_cli(directory),
                   PYTHONDONTWRITEBYTECODE="1")
        run.tick()
        try:
            proc = subprocess.Popen(command, env=env, cwd=source.path, start_new_session=True,
                                    stdin=subprocess.DEVNULL, stdout=sys.stderr)
        except OSError as exc:
            raise Error("launch_failed", task=run.current.task_id) from exc

        # A blocking Git call in the supervisor must not extend the worker budget.
        stopped = threading.Event()

        def watchdog():
            while not stopped.wait(0.2):
                try:
                    run.lease.check()
                except Error:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    return

        monitor = threading.Thread(target=watchdog, daemon=True)
        monitor.start()
        try:
            while proc.poll() is None:
                run.tick()
                service(run, directory)
                time.sleep(0.04)
            run.lease.check()
            if proc.returncode:
                raise Error("worker_failed", task=run.current.task_id, exit=proc.returncode)
        finally:
            stopped.set()
            monitor.join()
            try:
                stop_group(proc)
            except (OSError, subprocess.TimeoutExpired) as exc:
                run.lease.lost = True
                raise Error("stop_unconfirmed") from exc


def execute(store, entry, params, sources, *, minutes=None):
    config, _ = configuration(store)
    target = entry_target(config, entry)
    key = target["task_repo"]
    if key == config["issue_repo"]:
        source = store
    elif key in sources:
        source = sources[key]
        if isinstance(source, (str, os.PathLike)):
            source = Git(source)
    else:
        raise Error("source_required", task_repo=key)
    options = {} if minutes is None else {"minutes": minutes}
    run = Run(store, config, entry, params, **options)
    try:
        while not run.done:
            run.tick()
            sha, tasks = definitions(source, run.source_branch)
            task = run.current.task_id
            if task not in tasks:
                raise Error("unknown_task", task=task)
            run.priorities = {k: v.get("priority", 100) for k, v in tasks.items()}
            worker(run, source, sha, tasks[task]["command"])
            run.next()
    except (Exception, KeyboardInterrupt) as exc:
        if isinstance(exc, Error):
            error = exc
        elif isinstance(exc, KeyboardInterrupt):
            error = Error("cancelled")
        else:
            error = Error("runner_failed")
        if not run.done:
            try:
                run.next("failure")
            except Error as release:
                error.details["release"] = release.result()
        if error is exc:
            raise
        raise error from exc
    return {"status": "done", "run_id": run.lease.owner,
            "tasks": run.attempted, "skipped": run.skipped}
