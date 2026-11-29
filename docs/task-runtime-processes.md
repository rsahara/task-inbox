# Git process ownership

`task_runtime.git_support` bounds Git execution, closes owned pipes, stops process
groups on cancellation, and reports structured diagnostics without raw remote
output or credentials. It is part of the distributable package.

`TASKS_GIT_TIMEOUT_SECONDS` bounds each Git command and defaults to 60 seconds.
On hosts where materializing the working tree takes longer, set
`TASKS_GIT_WORKTREE_ADD_TIMEOUT_SECONDS` to override that deadline for
`git worktree add`. Both settings take a finite positive number of seconds.

Each Git command uses `maintenance.autoDetach=false` and `gc.autoDetach=false`.
When enabled, automatic maintenance remains a child of the owned Git command
within the same timeout. Adapters and caller-owned Git commands must preserve
the same contract.

Authority and I/O candidates and saved worker snapshots use `git commit` with
a private HEAD and a staging index loaded from the pinned parent. The staged
index represents files without materializing a checkout. Candidate creation
disables hooks, signing, and automatic maintenance for these Git invocations.
The resulting commit is published through the existing ref update and receipt
protocol.

An executor must reap orphaned descendants (for example Docker `--init`). This is
separate from the runtime's ownership protocol. A zombie already reparented to a
non-reaping PID 1 cannot be collected by another task. Do not kill or replace
PID 1, or release ownership merely because heartbeat stopped.

Cold-start fixture readiness is bounded separately from execution deadlines.
Process tests retain strict cancellation and exit checks on POSIX, with a Linux
subreaper probe for detached Git maintenance. A Linux pass alone does not certify
macOS cold-start behavior or an external executor's cancellation semantics.

```sh
python3 -W error::ResourceWarning -m unittest discover -s test -p git_process_test.py
```
