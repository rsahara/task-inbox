# task-inbox v2 · Issues, task repositories and runs

**Design proposal.** task-inbox is a Git-backed issue management toolset. A task repository can also use its primitives to start tasks, pass parameters, queue follow-up work and inspect live runs. An issue can move between tasks for its whole lifetime. A run can finish without ever opening an issue.

## Vocabulary and ownership

| Term | Meaning and owner |
| --- | --- |
| **Issue repo** | The repository that owns a collection of issues. Its inbox is the set of open issue branches. task-inbox provides create, list, get, conditional update and close. |
| **Task repo** | A repository of task sources, LLM instructions, scripts and environment definitions. It declares its entry tasks, owns their run state and hosts the optional GitHub Actions integration. |
| **Entry task** | An ordinary task selected as the first task of a run. Use `entrypoints` for the configuration list of task IDs. A task repo may declare zero, one or several. |
| **Run** | One invocation of one entry task and the task queue that follows it. Its identity is the originating task repo, entry task ID and run ID. A runner is the process that advances a run. |
| **Task data** | Inputs, outputs and business records chosen by the task. Examples include issue references, a reporting period, a file at a pinned commit, a database or an external service. The task owns access, writes and any archive it requires. |

The two repo roles can share one Git remote or use different remotes. Several entry tasks may use the same issue repo. A task repo can run a data-only workflow without configuring an issue repo. The task-inbox distribution can supply a workflow template. Its installed workflow belongs to the task repo.

## Git layout

| Repository and ref | Contents |
| --- | --- |
| Issue repo · `issues/<issue-id>` | One open issue in `issue.json`. The branch name stays fixed across assignee changes. |
| Task repo · `main` | Task definitions, an `entrypoints` list, priorities, repository mappings and the optional shared workflow |
| Task repo · `task-inbox/runtime/<entry-task-id>/<run-id>` | One run’s entry parameters, status, current task, queue, completed attempts, owner generation and heartbeat deadline |
| Task repo · `task-inbox/notify/<entry-task-id>` | Optional external wake for that entry, with the shared workflow file installed from task main |

Every live issue, runtime and notify ref points to a single parentless snapshot commit. Each update advances a revision. Create only if absent, update or delete only against the fetched tip, using `git push --force-with-lease=<ref>:<expected>`. The initial expected value is empty. A Git CLI or host-API adapter must implement the same comparison. A task starts from a clean, depth-one checkout of the latest fetched source main and pins its SHA for that step. Execution writes zero commits to main. Initial installation starts empty.

## Issue lifecycle

Use a fresh UUID per new issue. Qualify an issue reference as `{issue_repo, issue_id}` and a task reference as `{task_repo, task_id}`. Repository keys are canonical across participating repos and resolve through trusted configuration. Short local task names are convenient at the API boundary and are resolved before persistence. The issue ID identifies a case throughout its lifetime and carries no assumption about repeatable LLM output.

An issue records its title, domain state, assignee (a task reference or null), revision and task-defined data. Any task can read it. The workflow defines who may change it at each state. An assignment records responsibility. An explicit run request or queue operation determines execution. Returning an issue to a different assignee is one conditional issue push containing its results and new state. A stale writer re-reads the issue and re-evaluates the transition.

List open refs with `git ls-remote --heads <issue-remote> 'refs/heads/issues/*'`. A task with an explicit issue list can fetch just those refs together at depth one. For a full inbox view, batch-fetch new or changed tips and reuse cached documents. The terminal task verifies any required archive in its own store before deleting the issue branch against the archived tip. An archive failure leaves the issue open, and a newer tip makes the deletion fail.

## Run and queue operations

| Operation | Effect |
| --- | --- |
| `run request(entry, params)` | Create a queued run in the named task repo. Allocate the run ID once for the request. The entry task is the first step. |
| `run start(run)` | Claim that run by conditional update, record the owner and generation, and start or resume its queue. A second worker claiming the same live run gets busy. Other run IDs are independent. |
| `queue(task, params)` | Persist a proposed successor and its parameters under the current step. It becomes runnable when that step finishes successfully. Parameters can contain a list of qualified issues or other small values and data references. |
| `task finish(run)` | In one owner-checked runtime update, finish the current step and make its confirmed successors eligible. If the queue is empty, mark the run complete. |
| `heartbeat(run)` / `run status(entry[, run])` | Renew a live execution or inspect an entry’s runs, including queued, live, stale, blocked and terminal states. An unreadable ref or failed listing yields an unknown result. |

Inside a run the runner selects one task at a time, by task priority and then insertion order. If a task is queued twice before it starts, retain the ordered parameter batches for one invocation. Each task is attempted at most once per run. A request to queue an attempted task is reported to the caller as already attempted. A workflow that needs another pass can explicitly request a new run. Recovery of an interrupted attempt uses the persisted current step to reconcile work. An unsupported or paused task remains pending and is reported.

An issue-processing task can call `queue(review, {issues: [A, B]})`. A reporting task can call `queue(render, {report_ref: R})`. An empty parameter object is valid. Starting a task with no issue references requires no inbox scan. A recipient reads its actual inputs and checks any required issue state and assignment before acting. A deleted or reassigned issue is reported and omitted from work that required the old state.

For a handoff spanning repositories, stage the successor on the run ref, publish the issue or business updates, then finish the step. Staging first records where work was intended to go without letting the next task start early. If the runner stops after issue A was updated but before B was updated, the same run still holds the current step, its input references and its proposed queue. Recovery checks the task’s durable records. It can complete B, or explicitly narrow the successor’s input to the confirmed subset if the workflow permits partial success. Until then the staged successor stays pending. An ambiguous external effect leaves the step blocked for reconciliation. Retrying an unconfirmed finish begins by reading the runtime snapshot. A single Git push can make the run queue transition atomic, but a transaction spanning independent Git remotes or external services is unavailable.

## Runtime per entry and administrator-controlled concurrency

The runtime prefix belongs to one entry task. Each run uses its own ref underneath it. For example, two live runs of `feedback` and one of `report` produce three records. An entry status query lists and reads that prefix and returns the live run IDs and their count. “Are any runs live?” is an observation at read time. Simultaneous callers can both observe zero. Consult the scheduler for admission policy.

| Administrator’s choice | Optional GitHub Actions setting | Scope |
| --- | --- | --- |
| Allow concurrent runs | Omit a shared concurrency group | Distinct runs of the same or different entries may overlap. |
| Serialize one entry | Shared group derived from the canonical entry ID | Two feedback runs wait their turn. A report run can overlap. |
| Serialize all entries in a task repo | One fixed group across its launch paths | One participating Actions job executes runs at a time in that repo. |

Use the same group for automatic and manual Actions launch paths and disable cancellation of in-progress work when serialization is required. Actions concurrency covers participating jobs in that repository. A CLI or another host needs the same scheduler or a shared admission mechanism if the administrator requires exclusion across hosts. task-inbox always guards ownership of an individual run.

A heartbeat is written while a task executes, including bounded finish work. Proposed defaults are 60 seconds between renewals and 300 seconds until expiry. Between tasks the owner's reservation has a deadline. After expiry a recovery runner can claim the same run by increasing its generation. Old-generation runtime updates are rejected. A paused process may still affect an issue or an external system. Tasks handle conflicting issue tips and their own external effects. Terminal run records may be pruned according to the task repo’s retention policy. An old, ambiguous request for a pruned run requires reconciliation before re-creation.

## Starting through GitHub Actions

Install one workflow definition for all entries in the **task repo**. Keep its source on main and synchronize the same file to the opt-in wake refs. Listen for pushes to `task-inbox/notify/*` and for manual dispatch with an entry input. The workflow resolves the configured entry, checks out task main and invokes the runner. It uses no scheduled trigger. Issue updates, task-to-task queueing, heartbeats and closure use data/runtime refs and produce no additional Actions wake.

An external feedback submission can combine two operations in the caller interface:

1. Save or conditionally update the issue in the issue repo. Return its qualified reference once this succeeds.
2. Request a run of a configured entry in the task repo with that reference in its parameters. With the Actions integration, create the run ref and update the entry’s notify ref together using a same-remote conditional `git push --atomic`. Each request supplies a fresh wake value. The caller remembers the run ID and entry before attempting the push.

Return issue persistence and run request outcomes separately. If step 2 fails, retry that request with the original run ID and parameters. An existing matching request confirms acceptance. Resend only the wake if delivery needs repair. A raw push in a separate issue repo cannot by itself fire a push workflow in the task repo. The submission client needs access to both destinations, or a trusted caller with task-repo access must issue the run request. Saving an issue by itself remains a complete issue-management operation.

A wake points to durable queued runs. If Actions coalesces pending launches, the next worker drains queued records within its concurrency scope (the whole task repo for a repo-wide group). With parallel runs, independent workers claim available run IDs. A missed wake can be recovered by a later external wake or manual dispatch. Configure a credential whose wake push can trigger Actions and grant explicit access to the chosen issue repo when it is private. The job’s default token is scoped to its own repository. The Git-only integration needs atomic push support for the run-and-wake pair.

## Example and future cross-repository steps

A task repo named `workflows` declares two entrypoints, `feedback` and `report`. A feedback run receives two issue references from the `cases` issue repo, updates their state and queues `review` with those references. Independently, a report run reads a dataset and queues `render` with a pinned report file. Both runs can be live even if they started in the same second. Only the feedback flow needs access to cases.

**Initial scope.** The runner executes queued tasks from the run’s originating task repo. Store every queue target as a qualified task reference from the outset. Reject an unsupported external target explicitly while the caller can still revise the step.

**Future extension.** The originating runner could resolve an approved target such as `{task_repo: "report-tools", task_id: "render"}`, fetch that task repo’s main at depth one and pin the revision it executes. The originating entry retains the run ID, queue, runtime and concurrency policy. The external repo supplies task source. Starting a separately owned run in another repo would be an explicit run request with a separate lifecycle.

## Implementation acceptance checks

- Exercise co-located and separate repo roles, one shared issue repo with two entry tasks, and a run that reads only a dataset. Verify root snapshots and unchanged main refs.
- Start concurrent runs of the same entry and different entries. Verify live/queued/stale counts per entry, rejection of a second owner for one run, stale-generation heartbeat rejection and unknown status on read failure.
- Verify priority, insertion order, parameter batches, empty parameters and recovery before and after task finish. Interrupt a two-issue handoff between writes and recover from the originating run.
- Verify issue archive, conditional deletion and recovery after a lost reply. Check that changing an assignee alone does not start a run.
- On GitHub, test external feedback submission across repos, failure between saving the issue and requesting the run, coalesced wakes, manual recovery, the three concurrency settings and absence of extra workflow runs from internal updates.
- Keep task references qualified on disk. Check local resolution and explicit rejection of unsupported remote targets in the initial release.
