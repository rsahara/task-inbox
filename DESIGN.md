# task-inbox v2 · Issues, task repositories and runs

**Design proposal.** task-inbox is a Git-backed issue management toolset. A task repository can also use its primitives to acquire an entry for a run, pass parameters and advance its task queue. An issue can move between tasks for its whole lifetime. A run can finish without ever opening an issue.

## Vocabulary and ownership

| Term | Meaning and owner |
| --- | --- |
| **Issue repo** | The repository that owns a collection of issues. Its inbox is the set of open issue branches. task-inbox provides batch reads, local edits and conditional publication. |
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
| Task repo · `task-inbox/runtime/<entry-task-id>` | One reusable lease for the entry. The snapshot holds its revision, generation, idle or active state, and the active owner, lease expiry and fixed run deadline. |
| Task repo · `refs/tags/task-inbox/notify/<entry-task-id>/<nonce>` | Optional temporary lightweight tag pointing at an existing main commit for an external Actions wake |

Task IDs, including entry IDs, must match `^[a-z0-9][a-z0-9_-]*$`. Each occupies one ref component. Validate the ID and resolve it against the configured tasks. Only declared entries may start a run.

Every live issue and runtime branch points to a single parentless snapshot commit. Each update advances a revision. Create only if absent, update or delete only against the fetched tip, using `git push --force-with-lease=<ref>:<expected>`. The initial expected value is empty. Execution writes zero commits to main. Initial installation starts empty.

Each task uses the supplied clone and starts from a clean, depth-one checkout of the latest fetched source main. Pin the SHA for that task. The environment isolates concurrently used clones and their caches. The runner creates no linked worktrees. Operators wait for affected runs to finish before changing task logic, arguments or workflow configuration. Behavior across incompatible mid-run changes is undefined.

### Git transport

Use ordinary Git commands by default. An environment may implement the same operations through an adapter, including a hosting API. The runner owns the local working set and queue. The transport reads refs and snapshots in batches and publishes a set of `(ref, expected OID, candidate OID)` changes to one remote. An absent candidate requests conditional deletion. Each comparison must be enforced at the destination. Reading a ref and then writing unconditionally leaves a race.

Trust successful results. Record the returned or already known OIDs locally and skip verification reads and retransmission. On a failed batch, distinguish confirmed successes, rejected changes and uncertain outcomes. Only failures or uncertainty call for additional remote inspection. An adapter must report unsupported operations explicitly. One CLI fetch or push denotes one logical remote operation here. A hosting API may need more requests.

## Issue lifecycle

Use a fresh UUID per new issue. Qualify an issue reference as `{issue_repo, issue_id}` and a task reference as `{task_repo, task_id}`. Repository keys are canonical across participating repos and resolve through trusted configuration. Short local task names are convenient at the API boundary and are resolved when the runner accepts them. The issue ID identifies a case throughout its lifetime and carries no assumption about repeatable LLM output.

An issue records its title, domain state, assignee (a task reference or null), revision and task-defined data. Any task can read it. The workflow defines who may change it at each state. An assignment records responsibility. An entry start or a successor passed to the runner determines execution. A handoff publishes the result, new state and new assignee together on the issue branch.

**Workflow design guidance.** Prefer a single predecessor for each downstream task. If several sources need the same processing, gather the inputs at one entry and have that entry queue the shared work. Two entries can otherwise send the same issue to the same task concurrently. This is guidance for task authors. Issue records need no workflow ID, and the runner need not validate a workflow graph.

### Reading the inbox

Use one wildcard fetch for a full inbox view. Map `+refs/heads/issues/*` into a private local namespace for this issue repo and prune stale local refs only in that namespace. The issue branches already contain one root commit each. A depth-one source checkout can use the following fetch for the issue remote named `cases`.

```sh
git fetch --no-tags --prune --no-recurse-submodules --refmap= cases \
  '+refs/heads/issues/*:refs/task-inbox/cache/cases/*'
```

Read the fetched trees locally. A successful scan with zero matches represents an empty inbox. For a known subset, fetch just those refs together. If a ref disappears during a selective fetch, refresh the matching refs, mark missing issues as closed or absent and retry the remaining ones with a bounded retry count. A successful wildcard refresh can also supply the remaining documents. Report authorization and transport failures separately. Preserve the original expected tip of any locally edited issue across refreshes.

### Staging changes and `issue push`

Each task has a private working set per issue repo. Reads see its own staged changes. The usual sequence is to read a batch, make local edits, publish once at task completion, then pass the confirmed results to `run next`.

| Operation | Effect |
| --- | --- |
| `issue list` / `issue get` | Read the selected snapshot and retain each original tip. Reuse the local working set until a refresh is requested. |
| `issue create` / `issue update` | Stage a new issue or edit its local document. Repeated edits produce one final candidate for that issue. |
| `issue close` | Stage removal of the version read after the task verifies any required archive. Creating and closing the same unpublished issue cancels its pending creation. |
| `issue push` | Publish all pending creates, edits and closures for one remote in a single conditional multi-ref push. A clean working set sends nothing. |

Use an explicit expected OID per ref, with an empty expectation for creates. A failed archive leaves its issue open. Deletion targets the verified tip. Each changed issue gets one new root commit or one deletion. By default, unrelated refs can succeed independently. Parse per-ref results, for example with `git push --porcelain`. A failing process exit code can accompany successful updates. Clear each success immediately, retain conflicts for re-evaluation and retry only unresolved changes. Keep the original creation condition on a create retry. Never turn a failed edit into a create.

If a creation succeeded, its reply was lost and the issue was closed before a retry, the retry can recreate it. This rare outcome is undefined. There are no tombstones or delivery records.

**Local check at task completion.** Derive a dirty flag from pending changes across the current task's issue repos. Keep it in runner memory or a shared local staging file if CLI invocations are separate processes. Staging sets it, and publishing or cancelling the last pending edit clears it. With pending edits, `run next` requesting success returns `unpublished_changes` before modifying the queue or releasing the lease. The task may push, explicitly discard the remaining local edits or report failure. This check calls neither Git nor the adapter. Failure, cancellation and timeout can always end the run.

For example, a task edits A and B, archives C and stages its closure. Another writer changes B. One ordinary `issue push` can publish A and close C while reporting a conflict for B. The task may explicitly discard its local edit to B and pass only A to the successor. Otherwise it can resolve B or report failure. Already published changes survive. Discarding a local edit cannot undo a remote write.

**Storage choice.** Ten open issues can take one fetch to read and one push to update. Local object and ref work scales with changed issues. A single snapshot branch with one file per issue also supports a single fetch and push and gives whole-batch atomicity, but an unrelated arrival can invalidate the entire batch. The initial design keeps one branch per issue to isolate concurrent submissions and closures.

## The run API

One entry admits one live run. For example, while `feedback` holds its lease, a second `feedback` start returns `busy`, and `report` can start independently. There is one reusable runtime ref per entry and no registry of run requests. There are two public lifecycle operations.

| Operation | Result | Normal remote Git traffic for the runtime ref |
| --- | --- | --- |
| `run start(entry, params)` | Acquire the entry and return a local run handle with its first task, or a reason it could not start. | Read the entry ref. Claim an idle, definitely absent or expired ref with one conditional push. A known live owner needs only the read. |
| `run next(handle, outcome, successors)` | Check for pending edits locally before accepting success. Add successors to the existing queue. Return the next task and its parameters, or release the lease and return `done` when the entire queue is empty. | An intermediate transition is local. A final transition needs one conditional push. |
| Internal heartbeat | Extend the same lease while the run is alive, including between tasks. | One conditional push per renewal when due. |

`run start` combines admission and starting the run. There is no public `run request`, `run status` or `task finish`. Direct callers receive `busy` with the observed expiry, `unknown_entry` for a configuration error, or a transport reason such as access denied or unavailable. On a competing claim, read the winning tip before reporting its state. A lost write reply can leave the outcome unknown. Re-read the exact ref and confirm the unique owner and generation before launching the worker. If ownership or whether this invocation already launched the worker remains uncertain, do not launch another one. A caller can retry a rejected start later. A busy start does not reserve a turn.

The runner owns the queue for the lifetime of the process. Tasks return successors such as `review({issues: [A, B]})` or `render({report_ref: R})`. A local `queue` helper may collect them for `next`. An empty successor list still advances previously queued work. Pick the lowest numerical priority first and then insertion order. Merge ordered input batches for a task already waiting and attempt each task at most once per run. Report attempts to requeue an already attempted task. On failure or cancellation, discard unstarted local work, release the owned lease if possible, and report the outcome. A failed or unconfirmed release is reported separately. A task that cannot execute is reported explicitly.

## Run timeout, lease lifetime and Git cost

The proposed runner setting `run_timeout_minutes` defaults to **120 minutes** from acquisition of the entry at `run start`. This budget includes the entry task, all successors, LLM calls, any task-owned loops and issue publication. The runner enforces the deadline independently of the worker. Neither a task transition nor a heartbeat resets the budget. Time waiting for an Actions job to start precedes acquisition.

The default heartbeat interval is **5 minutes**. Each successful claim or renewal sets the lease expiry to the earlier of **15 minutes from that update** and **the original run deadline**. The runner renews independently of model responses and calls to `next`, including transitions between tasks. A 09:00 start has an 11:00 deadline even if the 10:55 heartbeat succeeds.

At the deadline the runner stops renewals and new work, requests cancellation of the current worker and its children, discards pending local work and reports `timed_out`. Block late task results and new issue pushes. An in-flight push may have reached the remote and requires reconciliation. Release only a still-owned lease after the worker stops, otherwise rely on expiry and the next conditional claim. Apply the same deadline check before launch, publication and renewal. An Actions job limit should allow for setup and cleanup around this runner budget.

For example, a claim at 09:00 sets the lease expiry to 09:15. If the 09:05 renewal fails, a successful renewal at 09:10 moves the expiry to 09:25. The run deadline stays at 11:00. Failed attempts do not extend the lease. Once the lease expiry and clock-skew allowance have passed, the next `run start` for that entry replaces the expired owner in one conditional push, increments the generation and starts a fresh run at the entry task. Expiry alone triggers no job. If a renewal wins the race, the contender reads the new expiry and returns `busy` while the lease is live.

The holder caches the last confirmed ref OID and serializes renewals and release. It can publish the next snapshot against that OID without a preceding fetch. The final push writes an idle snapshot with the revision advanced and generation retained. Keep the entry ref across runs. On a lost reply or conflict, read the current ref. Compare it with the attempted snapshot before deciding whether to retry. A newer generation can never be cleared by an old handle. Stop launching or publishing work once ownership is lost or a renewal cannot be confirmed by the local safe deadline. Reserve a clock-skew margin for expiry decisions. The lease grants one logical owner. A suspended worker can outlive its lease and still affect an external system.

For a successful uncontended run on an initialized entry, the runtime needs **one starting read, two successful pushes, and one extra push for each heartbeat due**. This is independent of the number of tasks in the run. Issue reads and writes, source checkouts, external wake pushes, and exceptional reconciliation are separate costs. A public status command would only incur traffic when called. Combining the state check and claim in `start` avoids a preflight round trip and the race such a check would leave.

### Checking ownership at `issue push`

External posters have no run lease. For a task running under a lease, the runner checks its last confirmed owner, generation, safe lease expiry and run deadline locally before publication. A lost lease blocks further attempts. If publication fails and a retry is needed, refresh the runtime before retrying, confirm the same active owner and generation within both time limits, and re-evaluate only the unresolved issue changes. A successful push requires no runtime read.

| Publication policy | Normal remote traffic per nonempty batch | If ownership changes while a push is in flight |
| --- | --- | --- |
| Standard, any repo | One conditional push of issue refs | An unchanged issue tip can still accept the old owner's write. Independent issues can succeed. |
| Optional atomic update, same remote | One atomic push of the runtime ref and all changed issue refs | If the takeover committed first, the entire stale batch is rejected. Any one issue conflict also rejects the whole batch. |

For the optional policy, serialize publication with heartbeat and release. Build a fresh parentless runtime snapshot with the revision advanced. Retain the active owner, generation, lease expiry and run deadline. Use [`git push --atomic`](https://git-scm.com/docs/git-push) with explicit expected OIDs for the runtime and every affected issue. The runtime must actually change in the transaction. A lease option naming an untouched ref supplies no such guarantee. Cache the new runtime OID on success for the next heartbeat or release. On an uncertain result, reconcile the runtime and affected issue refs before constructing a fresh attempt.

Only enable this policy when the destination and adapter support atomic multi-ref updates. Reject an unsupported configuration without silently weakening it. Git cannot make one atomic push across two repositories. A separate runtime read before a push would cost a round trip and still leave a race. Even in one repo, Git compares OIDs and cannot check wall-clock expiry. The atomic policy protects against a committed ownership change. A delayed write arriving after expiry but before takeover can still succeed.

**Possible later extension.** If a task repo uses exactly one separate issue repo for an entry, all starters could agree to keep that entry's sole runtime ref in the issue repo, qualified by task repo and entry ID. This would put both writes on one remote. The initial design keeps runtime in the task repo. A second copy would introduce a synchronization problem.

## Recovery with a process-local queue

A crash drops the local queue, its parameters and its attempted-task set. After expiry a caller starts again at the entry. Each task saves the issue state, data reference or input cursor that its workflow needs to recover. For example, if A was reassigned to review before the runner stopped, an intake entry can find outstanding reviews belonging to its flow and queue A again. If B was untouched, it is still at intake. A reporting entry that received a transient file reference needs its caller to submit that reference again or a durable manifest from which to read it. The common runner does not infer work from unrelated entries or guarantee exactly-once external effects. Exact resumption at the interrupted task would require a durable queue checkpoint, with additional writes or storage supplied by the workflow.

## Starting through GitHub Actions

Install one workflow file for all entries on the **task repo's default branch `main`**. GitHub [looks for workflows at the event's commit or ref](https://docs.github.com/en/actions/concepts/workflows-and-actions/workflows#workflow-triggers). A push of an orphan issue or notification snapshot without the file cannot select the workflow from main. A lightweight tag can point directly to a main commit containing the file. This requires no workflow synchronization, notification branch or new commit.

**Proposed Git-only wake, pending GitHub verification**

1. An external feedback client publishes issues in the issue repo. A submission that only saves data ends here. A push to another repo cannot trigger the task repo's push workflow.
2. To wake an entry, the trusted sender obtains the current task main commit, using a shallow fetch if needed. Push a new lightweight tag such as `refs/tags/task-inbox/notify/feedback/b7d2f18c` pointing to that commit, create-only. The temporary suffix keeps a leftover tag from blocking a later wake. It has no meaning to an issue or task. Return issue publication and notification results separately. Retry a failed wake independently of a saved issue.
3. Listen for [tag pushes](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#push) matching `task-inbox/notify/*/*`. Ignore deletion events. Validate the tag shape and resolve the entry against the allowlist on main. The workflow version comes from the tagged commit. Explicitly check out the latest main for task execution. Restrict the ability to create wake tags to trusted integrations, since the event commit determines the workflow before any job checks run.
4. The job removes the temporary tag against its event OID as best-effort cleanup, including on a busy start. It calls the same `run start` as a CLI caller. A missed cleanup can leave an inert tag for later removal. It cannot block a fresh wake. The eventual start result belongs to the job. Waiting for Actions capacity consumes no lease time.

The wake costs one tag creation push, a main fetch if needed and one cleanup push by the job. A sender needs credentials allowed to trigger Actions. [Pushes using the repository's `GITHUB_TOKEN`](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow) normally suppress new workflow runs. This makes the job token useful for cleanup with write permission. Grant access to a separate issue repo when required.

The same file accepts [`workflow_dispatch`](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_dispatch) on main with an entry input. The GitHub UI supports manual recovery. An external integration allowed to call the GitHub API can dispatch directly without tags. This is optional and outside the Git-only toolset.

An administrator may group automatic and manual Actions jobs by entry with `cancel-in-progress: false` to reduce busy starts. The Git lease also covers cooperating CLI runners. A busy or coalesced wake can leave saved inputs for the next external or manual start. The entry task reads pending work on its next invocation. A task that needs to pick up arrivals during the current run can refresh its inputs in a bounded loop within its own invocation. The common runner adds no polling or wake retries.

Replaying an identical tag push while that tag exists can be a no-op. A wake creates no queued run record and promises no one-to-one delivery. Entry tasks read durable inputs. Internal transitions, issue updates, runtime writes and workflow edits on main do not match the tag filter. There is no schedule.

## Example and future cross-repository steps

A task repo named `workflows` declares two entrypoints, `feedback` and `report`. A feedback run receives two issue references from the `cases` issue repo, updates their state and queues `review` with those references. Independently, a report run reads a dataset and queues `render` with a pinned report file. Both runs can be live even if they started in the same second. Only the feedback flow needs access to cases.

**Initial scope.** The runner executes queued tasks from the run’s originating task repo. Use a qualified task reference for each queue target from the outset. Reject an unsupported external target explicitly while the caller can still revise the step.

**Future extension.** The originating runner could resolve an approved target such as `{task_repo: "report-tools", task_id: "render"}`, fetch that task repo’s main at depth one and pin the revision it executes. The originating entry retains the run ID, queue, runtime and concurrency policy. The external repo supplies task source. Starting a separately owned run in another repo would be an explicit start with a separate lifecycle.

## Implementation acceptance checks

- Race two starts for one entry, including initial creation and expired-lease takeover. Only one runner may launch. A live owner returns busy. Another entry can start at the same time.
- Trace runtime operations for three tasks completing in under five minutes, including an empty successor list with pending siblings. Expect one initial read, two successful pushes and local intermediate transitions. Simulate a 16-minute model call with successful renewals at minutes 5, 10 and 15. Verify one missed renewal followed by success, then expiry after 15 minutes without a successful update.
- Simulate a lost claim, renewal and release reply. Confirm ambiguous outcomes by reading the single entry ref. Reject late renewals and release from an old generation.
- With a simulated clock, keep an LLM call blocked across successful renewals. Check the 120-minute limit, including an earlier task in the same run, a final capped renewal, cancellation, rejection of late results and takeover by a fresh start.
- Check empty and populated wildcard fetches in a shallow clone, pruning after the last closure, and selective fetch recovery when a branch disappears. Stage creation, repeated edits and deletion, then test one multi-ref push with partial success, a lost reply and a clean second push.
- Kill a runner after an issue handoff and before the next task. Start fresh at the entry and reconstruct only work discoverable in task-owned durable data. Test a data-only flow with an explicitly resubmitted parameter.
- Test separate and shared repository roles, conditional issue deletion, qualified task references, shallow source checkouts and unchanged main refs.
- Verify the local pending check across CLI calls, partial publication, canceling a creation, explicit discard and multiple issue repos. Count zero Git or adapter calls for the check and zero readbacks on successful pushes.
- Race an atomic issue batch against takeover and a competing edit. Check all-or-nothing rejection, cached runtime OID updates, unchanged lease times and refusal on unsupported transports. Test a retry after losing ownership with separate repos.
- On GitHub, verify two distinct wake tags on the same main SHA, a busy start, cleanup failure, deletion filtering, manual dispatch and no starts from main edits or internal operations. Verify the sender and job credentials separately.
