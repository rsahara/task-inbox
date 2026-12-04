# Git process ownership

`task_runtime.git_support` bounds Git execution, closes owned pipes, stops process
groups on cancellation, and reports structured diagnostics without raw remote
output or credentials. It is part of the distributable package.

`TASKS_GIT_TIMEOUT_SECONDS` sets a finite positive deadline in seconds for
each Git command, including `git worktree add`. The default is 60 seconds.
If cancellation arrives while Git is being stopped after a timeout, the
runtime propagates the cancellation after process cleanup.

Each Git command uses `maintenance.autoDetach=false` and `gc.autoDetach=false`.
When enabled, automatic maintenance remains a child of the owned Git command
within the same timeout. Adapters and caller-owned Git commands must preserve
the same contract.

The direct transport reads the current authority ref from the remote and
reuses its connected commit in a complete local repository. When it must
fetch objects, it disables automatic maintenance for that fetch. Transport
preflight also skips automatic maintenance while exercising the exact remote
fetch. Authority reads still complete shallow history before receipt
reconciliation. Hosts can run repository maintenance separately from task
execution.

When an object fetch times out, the direct transport cleans up the Git process
group and temporary ref. After confirming the group has disappeared, the
runtime waits 250 ms and repeats the same ref read
once, obtaining the current remote state. Each attempt has its own deadline.
A heartbeat retains its single shared read retry across all stores. Pushes
continue to use the original receipt reconciliation protocol.

Authority and I/O candidates and saved worker snapshots use `git fast-import`
to apply path changes to a pinned parent tree. Candidate creation uses a
private ref and skips checkout, index staging, hooks, signing, and automatic
maintenance. The runtime verifies the resulting tree changes before publishing
the commit through the existing ref update and receipt protocol.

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
