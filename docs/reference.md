# Commands and worker contract

Run `bin/task-inbox --help` in a source checkout. The installed `task-inbox`
command and the [standalone app](deployment.md) accept the same arguments.
Use `--repo PATH` before the command to select an issue clone. The CLI defaults
to the current directory.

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

## Worker and runner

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

## Python transport boundary

`task_inbox.git.Transport` defines the operations for custom Python integrations.
The included `Git` implementation uses the Git CLI. A provider adapter must
preserve immutable candidate IDs and conditional creation, replacement and
deletion. It must report rejected and uncertain writes via `PushError` and
enforce multi-ref atomicity when requested. The adapter must reject the whole batch on a conflict.

`Run.start(store, entry, params)` returns a local handle with `current` and
`issues`. An embedding supervisor supplies task priorities, calls `tick()`
regularly even during long worker calls, and uses `next(outcome, successors)`
to advance or release. For the included subprocess supervisor, use
`task_inbox.runner.execute(store, entry, params, sources)`. The source mapping
accepts clone paths or objects with `path`, `checkout()` and `documents()`.
For a custom branch, the source adapter must accept `checkout(branch=...)`
and fetch that exact branch. The same-repo case uses the store as the source.

See [the design](../DESIGN.md) for the Git layout and recovery rules.
