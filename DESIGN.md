# task-inbox v2 · Issues, task repositories and runs

**Design proposal.** task-inbox is a Git-backed issue management toolset. A task repository can also use its primitives to acquire an entry for a run, pass parameters and advance its task queue. An issue can move between tasks for its whole lifetime. A run can finish without ever opening an issue.

## Vocabulary and ownership

| Term | Meaning and owner |
| --- | --- |
| **Issue repo** | The repository that owns a collection of issues. Its inbox is the set of open issue branches. task-inbox provides create, list, get, conditional update and close. |
| **Task repo** | A repository of task sources, LLM instructions, scripts and environment definitions. It declares its entry tasks, owns their run state and hosts the optional GitHub Actions integration. |
| **Entry task** | An ordinary task selected as the first task of a run. Use `entrypoints` for the configuration list of task IDs. A task repo may declare zero, one or several. |
| **Run** | One invocation of an entry task and the queue of tasks that follows it. A runner holds the entry lease and advances that queue. Different entries can run concurrently. |
| **Task data** | Inputs, outputs and business records chosen by the task. Examples include issue references, a reporting period, a file at a pinned commit, a database or an external service. The task owns access, writes and any archive it requires. |

The two repo roles can share one Git remote or use different remotes. Several entry tasks may use the same issue repo. A task repo can run a data-only workflow without configuring an issue repo. The task-inbox distribution can supply a workflow template. Its installed workflow belongs to the task repo.

## Git layout

| Repository and ref | Contents |
| --- | --- |
| Issue repo · `issues/<issue-id>` | One open issue in `issue.json`. The branch name stays fixed across assignee changes. |
| Task repo · `main` | Task definitions, an `entrypoints` list, priorities, repository mappings and the optional shared workflow |
| Task repo · `task-inbox/runtime/<entry-task-id>` | One reusable lease for the entry. The snapshot holds its revision, generation, idle or active state, and the active owner and expiry. |
| Task repo · `task-inbox/notify/<entry-task-id>` | Optional external wake for that entry, with the shared workflow file installed from task main |

Every live issue, runtime and notify ref points to a single parentless snapshot commit. Each update advances a revision. Create only if absent, update or delete only against the fetched tip, using `git push --force-with-lease=<ref>:<expected>`. The initial expected value is empty. A Git CLI or host-API adapter must implement the same comparison. A task starts from a clean, depth-one checkout of the latest fetched source main and pins its SHA for that step. Execution writes zero commits to main. Initial installation starts empty.

## Issue lifecycle

Use a fresh UUID per new issue. Qualify an issue reference as `{issue_repo, issue_id}` and a task reference as `{task_repo, task_id}`. Repository keys are canonical across participating repos and resolve through trusted configuration. Short local task names are convenient at the API boundary and are resolved when the runner accepts them. The issue ID identifies a case throughout its lifetime and carries no assumption about repeatable LLM output.

An issue records its title, domain state, assignee (a task reference or null), revision and task-defined data. Any task can read it. The workflow defines who may change it at each state. An assignment records responsibility. An entry start or a successor passed to the runner determines execution. Returning an issue to a different assignee is one conditional issue push containing its results and new state. A stale writer re-reads the issue and re-evaluates the transition.

List open refs with `git ls-remote --heads <issue-remote> 'refs/heads/issues/*'`. A task with an explicit issue list can fetch just those refs together at depth one. For a full inbox view, batch-fetch new or changed tips and reuse cached documents. The terminal task verifies any required archive in its own store before deleting the issue branch against the archived tip. An archive failure leaves the issue open, and a newer tip makes the deletion fail.

## The run API

One entry admits one live run. For example, while `feedback` holds its lease, a second `feedback` start returns `busy`, and `report` can start independently. There is one reusable runtime ref per entry and no registry of run requests. There are two public lifecycle operations.

| Operation | Result | Normal remote Git traffic for the runtime ref |
| --- | --- | --- |
| `run start(entry, params)` | Acquire the entry and return a local run handle with its first task, or a reason it could not start. | Read the entry ref. Claim an idle, definitely absent or expired ref with one conditional push. A known live owner needs only the read. |
| `run next(handle, outcome, successors)` | After a successful task, add its successors to the existing queue. Return the next task and its parameters, or release the lease and return `done` when the entire queue is empty. | An intermediate transition is local. A final transition needs one conditional push. |
| Internal heartbeat | Extend the same lease while the run is alive, including between tasks. | One conditional push per renewal when due. |

`run start` combines admission and starting the run. There is no public `run request`, `run status` or `task finish`. Direct callers receive `busy` with the observed expiry, `unknown_entry` for a configuration error, or a transport reason such as access denied or unavailable. On a competing claim, read the winning tip before reporting its state. A lost write reply can leave the outcome unknown. Re-read the exact ref and confirm the unique owner and generation before launching the worker. If ownership or whether this invocation already launched the worker remains uncertain, do not launch another one. A caller can retry a rejected start later. A busy start does not reserve a turn.

The runner owns the queue for the lifetime of the process. Tasks return successors such as `review({issues: [A, B]})` or `render({report_ref: R})`. A local `queue` helper may collect them for `next`. An empty successor list still advances previously queued work. Pick the lowest numerical priority first and then insertion order. Merge ordered input batches for a task already waiting and attempt each task at most once per run. Report attempts to requeue an already attempted task. On failure or cancellation, discard unstarted local work, release the owned lease if possible, and report the outcome. A failed or unconfirmed release is reported separately. A task that cannot execute is reported explicitly.

## Lease lifetime and Git cost

The default heartbeat interval is **5 minutes**. The entry lease expires **15 minutes after the last successful claim or renewal**. The runner maintains one timer from `run start` through the final `run next`, including transitions between tasks and time spent waiting for an LLM. Renewals run independently of model responses and calls to `next`. A task can run for longer than 15 minutes while renewals continue.

For example, a claim at 09:00 sets the deadline to 09:15. If the 09:05 renewal fails, a successful renewal at 09:10 moves the deadline to 09:25. Failed attempts do not extend the lease. Once the deadline and clock-skew allowance have passed, the next `run start` for that entry replaces the expired owner in one conditional push, increments the generation and starts a fresh run at the entry task. Expiry alone triggers no job. If a renewal wins the race, the contender reads the new deadline and returns `busy` while the lease is live.

The holder caches the last confirmed ref OID and serializes renewals and release. It can publish the next snapshot against that OID without a preceding fetch. The final push writes an idle snapshot with the revision advanced and generation retained. Keep the entry ref across runs. On a lost reply or conflict, read the current ref. Compare it with the attempted snapshot before deciding whether to retry. A newer generation can never be cleared by an old handle. Stop launching or publishing work once ownership is lost or a renewal cannot be confirmed by the local safe deadline. Reserve a clock-skew margin for expiry decisions. The lease grants one logical owner. A suspended worker can outlive its lease and still affect an external system.

For a successful uncontended run on an initialized entry, the runtime needs **one starting read, two successful pushes, and one extra push for each heartbeat due**. This is independent of the number of tasks in the run. Issue reads and writes, source checkouts, external wake pushes, and exceptional reconciliation are separate costs. A public status command would only incur traffic when called. Combining the state check and claim in `start` avoids a preflight round trip and the race such a check would leave.

## Recovery with a process-local queue

A crash drops the local queue, its parameters and its attempted-task set. After expiry a caller starts again at the entry. Each task saves the issue state, data reference or input cursor that its workflow needs to recover. For example, if A was reassigned to review before the runner stopped, an intake entry can find outstanding reviews belonging to its flow and queue A again. If B was untouched, it is still at intake. A reporting entry that received a transient file reference needs its caller to submit that reference again or a durable manifest from which to read it. The common runner does not infer work from unrelated entries or guarantee exactly-once external effects. Exact resumption at the interrupted task would require a durable queue checkpoint, with additional writes or storage supplied by the workflow.

## Starting through GitHub Actions

Install one workflow definition for all entries in the **task repo**. Keep its source on main and synchronize the same file to the opt-in `task-inbox/notify/<entry>` refs. Listen for a push to these refs or for manual dispatch with an entry input. The executing job calls the same `run start` as a CLI caller. The lease clock begins once that job acquires the entry. Waiting for Actions capacity does not consume the lease.

An external feedback client first saves the issue in the issue repo. To wake a task it can then push a fresh notification on the chosen entry’s notify ref in the task repo. These two outcomes are returned separately. If notification fails, retry the wake without posting the issue again. A wake asks the entry to inspect its durable inputs. It creates no queued run record and carries no promise of one run per notification. The submitter can report a successful wake push immediately. The eventual start result, including `busy`, belongs to the Actions job. Direct callers of `run start` see the reason synchronously. A raw push to a separate issue repo cannot by itself trigger an Actions push workflow in the task repo.

An administrator may group automatic and manual Actions jobs by entry with `cancel-in-progress: false` to reduce busy starts. If a repo-wide group coalesces wakes for different entries, the integration must rescan durable inputs for all affected entries or re-wake them individually. The Git lease also covers cooperating CLI runners. A busy or missed wake can leave saved inputs waiting until a later external wake or manual launch. Workflows requiring guaranteed delivery of individual parameter sets must retain those inputs in their own data store. Internal transitions, renewals and issue closures do not trigger another workflow. There is no schedule. Use a credential whose notification push can trigger Actions and grant the job access to the chosen issue repo when needed.

## Example and future cross-repository steps

A task repo named `workflows` declares two entrypoints, `feedback` and `report`. A feedback run receives two issue references from the `cases` issue repo, updates their state and queues `review` with those references. Independently, a report run reads a dataset and queues `render` with a pinned report file. Both runs can be live even if they started in the same second. Only the feedback flow needs access to cases.

**Initial scope.** The runner executes queued tasks from the run’s originating task repo. Use a qualified task reference for each queue target from the outset. Reject an unsupported external target explicitly while the caller can still revise the step.

**Future extension.** The originating runner could resolve an approved target such as `{task_repo: "report-tools", task_id: "render"}`, fetch that task repo’s main at depth one and pin the revision it executes. The originating entry retains the run ID, queue, runtime and concurrency policy. The external repo supplies task source. Starting a separately owned run in another repo would be an explicit start with a separate lifecycle.

## Implementation acceptance checks

- Race two starts for one entry, including initial creation and expired-lease takeover. Only one runner may launch. A live owner returns busy. Another entry can start at the same time.
- Trace runtime operations for three tasks completing in under five minutes, including an empty successor list with pending siblings. Expect one initial read, two successful pushes and local intermediate transitions. Simulate a 16-minute model call with successful renewals at minutes 5, 10 and 15. Verify one missed renewal followed by success, then expiry after 15 minutes without a successful update.
- Simulate a lost claim, renewal and release reply. Confirm ambiguous outcomes by reading the single entry ref. Reject late renewals and release from an old generation.
- Kill a runner after an issue handoff and before the next task. Start fresh at the entry and reconstruct only work discoverable in task-owned durable data. Test a data-only flow with an explicitly resubmitted parameter.
- Test separate and shared repository roles, conditional issue deletion, qualified task references, shallow source checkouts and unchanged main refs.
- On GitHub, verify opt-in delivery, a busy Actions start, coalesced notifications, manual recovery and no extra workflow starts from internal transitions.
