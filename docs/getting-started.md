# Getting started

Set up a small feedback workflow with two workers. If you want to see the
result first, run the [local demo](../examples/two-repos/README.md).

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

Run `bin/task-inbox` from the root of your task-inbox checkout. No package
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
`task_repos` in that trusted file. For example, this configuration uses `release/next`
for every task from `defs`.

```json
{
  "issue_repo": "cases",
  "task_repos": {"defs": {"branch": "release/next"}},
  "entrypoints": {"feedback": {"task_repo": "defs", "task_id": "intake"}}
}
```

Use a short branch name such as `release/next` or `release/v2.1`. The runner resolves
the entry and branch once at admission. Each task fetches that branch at
depth one and checks out the fetched SHA detached in the supplied clone.
A missing branch fails the run. Parameters cannot change the branch. A dirty
source clone is rejected. Keep worker output outside that checkout and change
task logic only between runs. The runner never creates a worktree.

See [the command reference](reference.md) for staging, publishing and recovery.
For an installed CLI or a standalone app, see [deployment](deployment.md).
