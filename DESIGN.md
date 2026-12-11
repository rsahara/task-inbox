# task-inbox v2 design

Status: initial design draft.

A producer finishes its submission when its input is saved in the destination inbox. A task reads a batch of inputs, does its work, and saves the data it owns. On successful return, the runner removes the inputs the task reports as completed. The completion of a downstream task is outside the producer's lifecycle.

The first installation starts with empty state. Each task run starts from a clean checkout of the latest fetched source `main`. Runtime operations write zero commits to that branch. The source repository contains task instructions for the LLM, tools, scripts, environment definitions, and an optional shared Actions workflow. Each task controls access to its own data repository and any external services.

## Git storage

| Branch in the task source repository | Contents |
| --- | --- |
| `main` | Task definitions, handled inbox kinds, owned/read signal types, priority, instructions, and execution requirements |
| `task-inbox/runtime` | One repository-wide execution slot, its generation and owner, current task run, expiry and pause settings |
| `task-inbox/inbox/<task-id>` | Immutable inputs by ID, current revision, and compact deletion records |
| `task-inbox/signals/<task-id>` | Signals owned by that task |
| `task-inbox/notify` (opt-in) | A wake notification and the shared workflow definition |

Each state branch points to a single root commit. Every update replaces the snapshot. The manifest binds the snapshot to the repository, branch role, task ID where applicable, and a monotonically increasing revision. Removed inputs retain their ID and original input hash to identify late retries. Old Git objects can remain on the host until garbage collection. Capacity planning must account for the current inbox and deletion records.

The Git transport reads an explicit ref and its tree at depth one. It builds a new tree from that snapshot and creates a commit with no parent. Publication uses an atomic expected-old-OID comparison, equivalent to `git push --force-with-lease=<ref>:<expected> <remote> <candidate>:<ref>`. An empty expected value creates the ref only if it is absent. On conflict, fetch the new tip and reapply the operation. On a lost reply, inspect the current records before retrying. A read failure cannot establish absence. A transport implemented through a host API must support the same conditional root replacement. The runtime, inbox and signal reads do not require commit ancestry.

## Inbox batches and atomicity

An inbox entry has a destination, producer-supplied ID, kind, small input or a reference such as repository/commit/path, and registration metadata. Reusing an ID with the same input is a retry. Reusing it with different input is a conflict. The input hash covers immutable producer input and excludes the registration time and revision assigned by the store.

1. At task start, fetch the inbox once and capture the selected entries with their IDs, input hashes and payloads or references. This is the batch the worker receives.
2. The task processes the batch and saves its business outputs. On normal return it identifies the subset durably completed. Failure, cancellation, or an indeterminate result leaves the batch available for a later run.
3. At finish, fetch the **current** inbox. For the completed subset, verify membership and input hashes against the captured batch. Replace the matching live records with deletion records in one candidate snapshot. Preserve arrivals, skipped inputs, and unrelated concurrent changes. An already removed matching record needs no further change.
4. Push the candidate against the tip just fetched. The remote sees the whole cleanup in one update. A competing push causes a fresh read and rebuild using the same completed subset. If the reply is lost, inspect the deletion records. A retry limit leaves unconfirmed cleanup visible in the run's response.

For example, a worker captures A and B, completes A, and receives C while it is working. One conditional update removes A from the live inbox. B and C remain. The sender has no acknowledgement to wait for.

| Scope | Atomicity in this design |
| --- | --- |
| Adding a batch to one inbox, or removing a completed subset from one inbox | One tree, one new root commit, one conditional ref update. Readers see the snapshot before or after the update. |
| Sending to task B and removing the source inputs from task A | Two independently durable operations in the initial design. A crash between them can cause A to send again. A producer can reuse a stable destination ID and the same payload when the same logical request is easy to identify. |
| Grouping several Git ref changes on one remote | Git can apply them together with `git push --atomic` if the server supports it. This requires preparing every candidate, comparing every expected tip and retrying the group on conflict. Grouping a downstream send with cleanup would defer that send until finish. It is outside the initial protocol. |
| Executing an LLM, updating a separate data repo or calling an external service | These operations complete independently of the inbox push. Tasks that need replay protection can store an operation ID or look up their previously saved result. A task processing the same input again is a supported recovery case. |

## Operations and ownership

- **Setup.** Initialize the runtime snapshot once. Create each task's inbox and signal ref on first write.
- **Inbox.** Add, get, list and remove entries. Reads return registered input. A successful add confirms remote persistence. Task-to-task requests use the destination inbox.
- **Signal.** Add, get, list and remove an owner's signals. Writers follow the convention that only the owning task or its operator changes these records. Signal ownership is a cooperation rule among trusted writers. Publishing a signal does not launch another task.
- **Status and pause.** Read the runtime tip for idle, reserved, running or stale. Report unavailable on read failure. Pause/resume controls new admission for a task or the repository.
- **Start.** A runner conditionally acquires an idle or expired slot, increments the generation and pins its invocation identity. A live competing owner returns busy. Before launching a task, recheck pause, fetch source main at depth one, pin its SHA, capture the batch and record the current run ID. A caller should offer only tasks supported by its executor. An automatically selected task whose inbox is empty at capture is skipped. Explicit manual invocation can run with an empty inbox.
- **Heartbeat.** Refresh only during a task run, including bounded finish work. Defaults are a 60-second interval and a 300-second expiry. Renewal checks the runner identity, generation, task run ID and deadline. Runners use synchronized clocks with an allowance for clock skew.
- **Finish.** After the inbox cleanup attempt, close the current task run with an owner-checked runtime update. Between tasks the runner holds a time-limited reservation without heartbeats. It must start the next run or release the slot before the reservation expires. The initial scan also has a reservation deadline.

A later runner can replace an expired slot without proof of physical process termination. A late heartbeat or finish from the old generation cannot change the new slot. An old process could still affect an external system. The task owns that system's concurrency and idempotency rules. If a start reply is lost, launch only when the original invocation confirms its live slot and can establish it has not already launched the worker. Otherwise allow recovery through expiry.

## Draining work

The runner scans eligible inboxes on entry and after each task finishes. Keep one candidate per task. Pick the lowest numerical priority, then the earliest insertion into the candidate list. When several inboxes are first observed in the same scan, use their oldest live registration time and then task ID as a deterministic tie-breaker. An enqueue into an already queued task preserves its position.

Attempt a task at most once per runner invocation, including failures. Keep that set only for the current invocation. For example, if A sends to B and C, and C has higher priority, the order is A, C, B. If B sends back to A, leave the new request for the next external wake or manual invocation. Report deferred tasks when the runner releases the slot. Business history and output storage belong to the tasks.

## GitHub Actions opt-in

Maintain one workflow definition for all tasks. Keep the source in `.github/workflows/inbox-wake.yml` on main. Install the same file on the notify branch so GitHub can read it at the pushed ref. Sync the copy when the definition changes. The workflow checks out source main, invokes the shared runner and lets that runner select eligible tasks.

| Entry point | Behavior |
| --- | --- |
| External feedback submission | First push to the destination inbox. Optionally push a wake notification to the notify branch. Return storage and notification outcomes separately. |
| An already running task | Write only the destination inbox. The current runner rescans at task completion. Inbox and signal branches carry data only. |
| Manual dispatch | The same workflow can rescan all eligible tasks or start an explicitly selected task. |

The workflow listens for pushes to the notify branch and for manual dispatch. There is no Actions schedule. Use a trusted notification credential whose push can trigger a workflow. Grant conditional force updates on the required state refs and protect source main. Coalesce automatic notifications without cancelling a running job. Replaced pending notifications are harmless because the next runner scans current inboxes. Give an explicitly targeted manual run its own wait for the Git slot. After a failed notification or a bounded wait timeout, a later wake or manual invocation can pick up saved inputs.

## Acceptance checks for implementation

- Two shallow clones can add concurrently, remove a completed subset amid new arrivals, and recover after a lost push reply. Each state ref has one reachable commit and source main retains its OID.
- Stop a producer after a downstream push but before source cleanup. Its input remains available. Replaying the same destination ID and payload preserves one destination entry. Tasks must tolerate replay when a stable operation identity is unavailable.
- Competing starts produce one valid slot owner. Verify heartbeat/takeover races, absence of heartbeats between tasks, and rejection of stale runtime writes.
- Verify batch failure, partial completion, priority ordering and once-per-runner execution. New input for an already attempted task survives until the next invocation.
- In an authorized GitHub test repository, verify the chosen credential and branch rules, the single shared workflow, external notification and manual start, and runner-internal sends that produce no additional Actions run.
