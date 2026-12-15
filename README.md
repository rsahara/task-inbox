# task-inbox v2

Run a queue of tasks against a Git-backed issue inbox. The **task repo** supplies
task definitions. The **issue repo** holds the issues, entry leases and optional
automation. They can be the same repository. A run writes to neither main branch.

**Alpha 2** implements [the v2 design](DESIGN.md). Test with new repositories
and synthetic inputs. The Git layout and worker contract may change before
stable release. v1 data is not imported.

## Try the alpha

For the shortest trial, extract the starter ZIP and run `python3 try.py` from
its root. It exercises intake and review using two local Git remotes and
checks that both main branches stay unchanged. No GitHub or LLM account is
needed. See [the two-repository guide](examples/two-repos/README.md) for setup.

Use the standalone Python application or install the wheel in a dedicated
environment. Both contain the same CLI. No PyPI lookup is needed.

```sh
python3 task-inbox-2.0.0a2.pyz --version

python3 -m venv .venv
.venv/bin/python -m pip install --no-index task_inbox-2.0.0a2-py3-none-any.whl
.venv/bin/task-inbox --version
```

Expected output is `task-inbox 2.0.0a2` (release label `v2.0.0-alpha.2`).
In the examples below, replace `bin/task-inbox` with the installed command
or `python3 /absolute/path/to/task-inbox-2.0.0a2.pyz` when using a distribution.

## Requirements

- Python 3.10+ on Linux, macOS or WSL, with the standard library and modern Git.
- A dedicated, clean clone for each concurrent runner, with an `origin` remote.
  Shallow clones are supported. Configure a Git author and committer identity
  for writing snapshots. An external submitter should have a separate clone.
- The issue repo must allow creating, replacing and deleting the managed refs.
  In-run issue publication requires atomic multi-ref push and exact expected
  OID checks. Test your server, branch rules and credentials before deployment.
  The tool fails a guarded publication on an unsupported server.
- Run only trusted task definitions and scripts. The runner executes commands
  locally under its own user. Task code is responsible for handling untrusted
  issue text, credentials and external effects safely.

Run `bin/task-inbox` directly from a checkout of this branch. No package
installation or background service is required.

## Try one run

Use a disposable issue repo with an existing main branch. In this example a
single repo named `cases` supplies both roles. Commit these two configuration
files to its main branch as initial setup.

**task-inbox.json**

```json
{
  "issue_repo": "cases",
  "entrypoints": {
    "feedback": {"task_repo": "cases", "task_id": "intake"}
  },
  "run_timeout_minutes": 120
}
```

**tasks.json**

```json
{
  "intake": {
    "command": ["python3", "intake.py"],
    "priority": 10
  },
  "review": {
    "command": ["python3", "review.py"],
    "priority": 20
  }
}
```

For a minimal round trip, add these synthetic workers to the same source main.
The first worker assigns new issues and also picks up unfinished reviews after
a previous run stopped.

**intake.py**

```python
import json
import os
import subprocess

def call(*args):
    return json.loads(subprocess.check_output([os.environ["TASK_INBOX"], *args]))

ready = []
for case in call("issue", "list"):
    key = case["issue_id"]
    if case["state"] == "open":
        case = call("issue", "update", key, "--state", "ready",
                    "--assignee", "cases/review")
    if case["state"] == "ready" and case["assignee"] == {"task_repo": "cases", "task_id": "review"}:
        ready.append(key)
call("issue", "push")
if ready:
    call("queue", "review", "--params", json.dumps({"issues": ready}))
```

**review.py**

```python
import json
import os
import subprocess
from pathlib import Path

def call(*args):
    return json.loads(subprocess.check_output([os.environ["TASK_INBOX"], *args]))

payload = json.loads(Path(os.environ["TASK_INBOX_INPUT"]).read_text())
keys = [key for batch in payload["batches"] for key in batch["issues"]]
for case in call("issue", "get", *keys):
    if case["state"] == "ready" and case["assignee"] == {"task_repo": "cases", "task_id": "review"}:
        call("issue", "update", case["issue_id"], "--state", "reviewed", "--assignee", "-")
call("issue", "push")
```

Once these four files are on the remote main, run these commands from the
tool checkout. Substitute the path to your dedicated clone.

```sh
cases=/path/to/cases
bin/task-inbox --repo "$cases" issue create "Sample feedback" --data '{"text":"Example"}'
bin/task-inbox --repo "$cases" issue push
bin/task-inbox --repo "$cases" run start feedback
bin/task-inbox --repo "$cases" issue list --refresh
```

The run should report `["intake", "review"]` and the issue should now have
state `reviewed`. The example keeps the result open for inspection. Once a
task has verified any required archive, it can stage `issue close UUID` and
then publish the deletion with `issue push`.

### Separate task repo

Keep `task-inbox.json` in the issue repo. Put `tasks.json` and the worker
files in the task repo. Change the entry's `task_repo` key and the sample
assignee names to match your task repo, e.g. `defs` and `defs/review`.
Supply the mapping using a trusted local path. A source checkout needs read
access to its own origin.

```sh
bin/task-inbox --repo /path/to/cases run start feedback --source defs=/path/to/defs
```

The issue repo always provides `task-inbox.json` from `main`. By default the
runner reads task sources from `main` too. To try a different branch, set
`task_repos` in that trusted file. For example, this configuration uses `v2`
for every task from `defs`.

```json
{
  "issue_repo": "cases",
  "task_repos": {"defs": {"branch": "v2"}},
  "entrypoints": {"feedback": {"task_repo": "defs", "task_id": "intake"}}
}
```

Use a short branch name such as `v2` or `release/v2.1`. The runner resolves
the entry and branch once at admission. Each task fetches that branch at
depth one and checks out the fetched SHA detached in the supplied clone.
A missing branch fails the run. Parameters cannot change the branch. A dirty
source clone is rejected. Keep worker output outside that checkout and change
task logic only between runs. The runner never creates a worktree.

## Command contract

Commands emit JSON on stdout and errors on stderr. A busy start exits with
code 3. A task command is an argument list. Its working directory is the task
clone, stdin is closed for input, and worker output goes to the runner's stderr.
A zero exit requests a successful transition. Failure discards queued work.

| Command | Effect |
| --- | --- |
| `issue list [--refresh]` | Read the full inbox in one wildcard fetch, then use the local working set. |
| `issue get UUID... [--refresh]` | Read selected issues together. Missing issues are omitted. |
| `issue create TITLE` | Stage an issue and return its UUID. |
| `issue update UUID` | Stage field replacements. Repeated edits advance the revision once per batch. |
| `issue close UUID` | Stage deletion against the original tip. |
| `issue discard [UUID...]` | Discard the named local edits or all edits. Re-read afterward to resolve a conflict. |
| `issue push` | Publish the pending changes. Empty batches perform no remote operation. |
| `queue TASK [--params JSON]` | During a worker invocation, enqueue a local task with an object parameter batch. |
| `run start ENTRY [--params JSON] [--timeout-minutes N]` | Drive the entry and all queued successors to completion. |
| `notify ENTRY` | Push a temporary lightweight tag pointing to issue repo main. Requires an external trigger to start a job. |

Create and update accept `--state`, `--data` (a replacement JSON object) and
`--assignee REPO/TASK` or `--assignee -`. Update also accepts `--title`.
Use `--data -` to read the replacement JSON object from standard input until EOF.
For example, `bin/task-inbox issue update "$id" --data - < data.json` stages a
large document without passing its contents as a command-line argument.
Workers can supply the JSON through a pipe to the CLI subprocess.

Use lowercase letters, digits, underscores and hyphens for keys and IDs,
starting with a letter or digit. Issue IDs are UUIDs.

External CLI calls keep a private staging file under the clone's Git directory.
Use `--refresh` to see later changes by other callers. Refresh preserves pending
edits and their expected tips. External publication can succeed per issue.
An interrupted creation followed by deletion and a retry can recreate the issue.

### Worker and runner

Workers inherit the absolute command path in `TASK_INBOX` and the path to their
JSON input in `TASK_INBOX_INPUT`. Input contains `entry_id`, `run_id`,
`issue_repo`, `task_repo`, `task_id`, `source_branch`, `source_sha` and an ordered `batches`
array. Preserve `TASK_INBOX_SESSION` in child calls so they use the supervisor's
working set. The supervisor handles local file requests in a private temporary
directory. Worker tools need no socket or remote API. Only the supervisor
publishes run changes. Each task gets a fresh working set.

The lowest numerical priority runs first, then FIFO. Waiting tasks merge
parameter batches. An already attempted task is recorded in `skipped`. Use
`queue repo/task` for a qualified target. Cross-repo successors are reserved
for a later version. The queue is local and disappears on a crash.

The CLI invokes the Python `Run.next()` API automatically after the worker
exits. A successful exit with unpublished changes fails the step and stops
the run. Workers should resolve conflicts before exiting. The Python API
returns `unpublished_changes` before advancing, so an embedded caller can
resolve edits and try again. A successful push is never read back or replayed.

During a run, each nonempty publication advances the entry's runtime revision
and changes all selected issues in one atomic push. A single conflict rejects
the entire batch. An issue write never extends the lease. Heartbeats run every
5 minutes, leases last 15 minutes with a 5-second clock margin, and the default
run budget is 120 minutes. Keep clocks synchronized. An expired slot is reclaimed
at the next start. Git guards against an already committed takeover, but cannot
enforce server time or undo external effects. The supervisor stops the worker's
process group on timeout. Detached services and durable recovery belong to the
task or hosting environment.

### Python transport boundary

`task_inbox.git.Transport` defines the operations for custom Python integrations.
The included `Git` implementation uses the Git CLI. A provider adapter must
preserve immutable candidate IDs and conditional creation, replacement and
deletion. It must report rejected and uncertain writes via `PushError` and
enforce multi-ref atomicity when requested. A series of REST writes is unsafe.

`Run.start(store, entry, params)` returns a local handle with `current` and
`issues`. An embedding supervisor supplies task priorities, calls `tick()`
regularly even during long worker calls, and uses `next(outcome, successors)`
to advance or release. For the included subprocess supervisor, use
`task_inbox.runner.execute(store, entry, params, sources)`. The source mapping
accepts clone paths or objects with `path`, `checkout()` and `documents()`.
For a custom branch, the source adapter must accept `checkout(branch=...)`
and fetch that exact branch. The same-repo case uses the store as the source.

## Optional GitHub Actions setup

Copy [the template](templates/task-inbox.yml) to
`.github/workflows/task-inbox.yml` on issue repo main. Put the verified
standalone app at `tools/task-inbox.pyz` in that repo, or set the repository
variable `TASK_INBOX_REF` to a reviewed release tag or full commit SHA of
`rsahara/task-inbox` to check out the tool instead. Allow only trusted senders to create
`task-inbox/notify/*/*` tags. The tagged commit determines the workflow
before the job runs. The template needs write access to the issue repo. For
a separate source, configure repository variables `TASK_INBOX_SOURCE_REPO`
(owner/name) and `TASK_INBOX_SOURCE_KEY` (e.g. `defs`). Supply a read-only
`TASK_INBOX_SOURCE_TOKEN` secret for a separate private repository. The
workflow reads the task branch from the same `task_repos` mapping.

External senders can call `notify feedback` after saving their issues. A tag
push made with the repository's `GITHUB_TOKEN` generally suppresses downstream
workflows. The job attempts tag cleanup, then calls the same runner as the CLI.
A failed wake can be retried independently of the issue submission. A busy run
does not reserve another turn. Use manual dispatch to pick up saved inputs if
needed. There is no schedule. Verify trigger delivery and permissions in your
own installation before relying on automation.

## Build a distribution

Run `python3 bin/build-release` in the source tree for the standalone app,
starter ZIP, workflow template and SHA-256 manifest in `dist/`. The builder
uses only the standard library and includes an explicit list of files.
Add `--wheel` to build the installable Python wheel too. This build option
needs pip, setuptools 77+ and wheel installed in the build environment.
Use `sha256sum -c SHA256SUMS` (or `shasum -a 256 -c SHA256SUMS` on macOS)
in the output directory to check the files against a trusted manifest.

## Tests

```sh
python3 -W error::ResourceWarning -m unittest discover -s test -p '*test.py'
```

The tests use temporary local Git remotes, synthetic tasks and worker processes.
No GitHub credentials or model calls are required.
