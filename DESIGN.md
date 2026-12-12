# task-inbox v2 · Issue management and task execution with Git

**Initial implementation.** A task repo supplies the definitions. An issue repo owns the inbox and coordinates execution. A runner reads the definitions, runs the tasks and publishes their issue changes to the same Git repository that holds its execution lease. The core works with ordinary Git. GitHub Actions is an optional way to start a runner. See the [Python CLI and worker contract](README.md).

## Vocabulary and ownership

| Term | Meaning and owner |
| --- | --- |
| **Task repo** | Stores task definitions, LLM instructions, scripts, environment definitions and priorities. The runner only needs read access to these sources. |
| **Issue repo** | Stores the open issues, the entry configuration, one runtime branch per entry and the optional workflow. Its single inbox is the set of open issue branches. |
| **Entry task** | A task enabled as a starting point in the issue repo's `entrypoints` mapping. Each entry ID selects a trusted task repo and a task defined there. |
| **Run** | One invocation of an entry and its local queue of successors. The runner holds the lease for that entry in the issue repo throughout the run. |
| **Task data** | Inputs, outputs and business records chosen by the task. Examples include issue references, a reporting period, a file at a pinned commit, a database or an external service. The task owns access, writes and any archive it requires. |

The roles can share one physical repository or use two. Each run binds to **one issue repo**. The runtime and every issue updated by that run must be on that same Git remote. Other business data can live elsewhere. A data-only run uses the issue repo for the entry and lease, even if the inbox is empty. It never needs to fetch or create issues.

For example, the issue repo `cases` enables `feedback` from the task repo `workflows`. An operator can reuse the same definitions in another issue repo with its own inbox and independent execution slots. There is no separate runtime repository.

## Git layout

| Repository and ref | Contents |
| --- | --- |
| Task repo · configured branch (default `main`) | Task sources and definition metadata |
| Issue repo · `main` | Trusted task repo mappings, enabled entries and one optional shared workflow |
| Issue repo · `issues/<issue-id>` | One open issue in `issue.json`. The branch name stays fixed across assignee changes. |
| Issue repo · `task-inbox/runtime/<entry-id>` | One reusable lease. The snapshot holds the revision, generation, idle or active state, active owner, lease expiry and fixed run deadline. |
| Issue repo · `refs/tags/task-inbox/notify/<entry-id>/<nonce>` | Optional temporary lightweight tag pointing to an existing **issue repo main** commit |

Task and entry IDs must match `^[a-z0-9][a-z0-9_-]*$`. Entry IDs are unique within an issue repo. Resolve each entry to one `{task_repo, task_id}` using trusted configuration on its main. Reject duplicate entries and unknown targets. A tag or issue payload cannot select an arbitrary source URL. The same mapping applies to CLI and automated launches.

Every live issue and runtime branch points to a single parentless snapshot commit. Each update advances a revision. Create only if absent, update or delete only against the fetched tip, using `git push --force-with-lease=<ref>:<expected>`. The initial expected value is empty. Execution writes zero commits to either main. An initial installation needs no issue or runtime branches.

The runner resolves `task_repos.<task_repo>.branch` from the issue repo's `task-inbox.json` at admission. It defaults to `main` when omitted. Only this trusted configuration can select the branch. A missing configured branch fails the run. Each task uses the supplied clone and starts from a clean, depth-one checkout of the latest fetched tip of that branch. Pin the SHA for that task. The environment isolates concurrently used clones and their caches. The runner creates no linked worktrees. Operators wait for affected runs to finish before changing task logic, arguments or workflow configuration. Behavior across incompatible mid-run changes is undefined.

### Git transport

Use ordinary Git commands by default. An environment may implement the same operations through an adapter, including a hosting API. The runner owns the local working set and queue. The transport reads refs and snapshots in batches and publishes a set of `(ref, expected OID, candidate OID)` changes to one remote. An absent candidate requests conditional deletion. Each comparison must be enforced at the destination. Reading a ref and then writing unconditionally leaves a race. The server and adapter must also support atomic multi-ref pushes for issue writes inside a run. Report missing support explicitly.

Trust successful results. Record the returned or already known OIDs locally and skip verification reads and retransmission. On a failed batch, distinguish confirmed successes, rejected changes and uncertain outcomes. Only failures or uncertainty call for additional remote inspection. An adapter must report unsupported operations explicitly. One CLI fetch or push denotes one logical remote operation here. A hosting API may need more requests.

## Issue lifecycle

Use a fresh UUID per new issue. Qualify an issue reference as `{issue_repo, issue_id}` and a task reference as `{task_repo, task_id}`. Repository keys are canonical across participating repos and resolve through trusted configuration. Short local task names are convenient at the API boundary and are resolved when the runner accepts them. The issue ID identifies a case throughout its lifetime and carries no assumption about repeatable LLM output.

An issue records its title, domain state, assignee (a task reference or null), revision and task-defined data. Any task can read it. The workflow defines who may change it at each state. An assignment records responsibility. An entry start or a successor passed to the runner determines execution. A handoff publishes the result, new state and new assignee together on the issue branch.

**Workflow design guidance.** Prefer a single predecessor for each downstream task. If several sources need the same processing, gather the inputs at one entry and have that entry queue the shared work. Two entries can otherwise send the same issue to the same task concurrently. This is guidance for task authors. Issue records need no workflow ID, and the runner need not validate a workflow graph.

### Reading the inbox

Use one wildcard fetch for a full inbox view. Map `+refs/heads/issues/*` into a private local namespace for this issue repo and prune stale local refs only in that namespace. The issue branches already contain one root commit each. A depth-one issue repo checkout can use the following fetch for the issue remote named `cases`.

```sh
git fetch --no-tags --prune --no-recurse-submodules --refmap= cases \
  '+refs/heads/issues/*:refs/task-inbox/cache/cases/*'
```

Read the fetched trees locally. A successful scan with zero matches represents an empty inbox. For a known subset, fetch just those refs together. If a ref disappears during a selective fetch, refresh the matching refs, mark missing issues as closed or absent and retry the remaining ones with a bounded retry count. A successful wildcard refresh can also supply the remaining documents. Report authorization and transport failures separately. Preserve the original expected tip of any locally edited issue across refreshes.

### Staging changes and `issue push`

Each task has a private working set bound to the run's issue repo. Reads see its own staged changes. The usual sequence is to read a batch, make local edits, publish once at task completion, then pass the confirmed results to `run next`. An external caller may also manage issues directly without starting a run.

| Operation | Effect |
| --- | --- |
| `issue list` / `issue get` | Read the selected snapshot and retain each original tip. Reuse the local working set until a refresh is requested. |
| `issue create` / `issue update` | Stage a new issue or edit its local document. Repeated edits produce one final candidate for that issue. |
| `issue close` | Stage removal of the version read after the task verifies any required archive. Creating and closing the same unpublished issue cancels its pending creation. |
| `issue push` | Publish the pending creates, edits and closures in one push. Include the entry's runtime update when running under a lease. A clean working set sends nothing. |

Use an explicit expected OID per ref, with an empty expectation for creates. A failed archive leaves its issue open. Deletion targets the verified tip. Each changed issue gets one new root commit or one deletion. Keep the original creation condition on a create retry. Never turn a failed edit into a create.

- **Inside a run**, the runner publishes the entire batch and the entry's runtime revision atomically. A definite rejection leaves all edits pending. A run cannot switch to the external posting path on failure.
- **Outside a run**, a poster has no lease. Independent issue refs can succeed separately. Parse per-ref results, for example with `git push --porcelain`. A failing exit code can accompany successful updates. Clear each success immediately and retry only unresolved changes.

If a creation succeeded, its reply was lost and the issue was closed before a retry, the retry can recreate it. This rare outcome is undefined. There are no tombstones or delivery records.

**Local check at task completion.** Derive a dirty flag from pending changes in the current task's working set. Keep it in runner memory or a shared local staging file if CLI invocations are separate processes. Staging sets it, and publishing or cancelling the last pending edit clears it. With pending edits, `run next` requesting success returns `unpublished_changes` before modifying the queue or releasing the lease. The task may push, explicitly discard the remaining local edits or report failure. This check calls neither Git nor the adapter. Failure, cancellation and timeout can always end the run.

For example, a running task edits A and B, archives C externally and stages its closure. Another writer changes B. The atomic push rejects all three issue changes and the runtime update. The external archive may already exist. After confirming ownership, the task can resolve B or explicitly discard its pending edit to B, then publish A and the closure of C together. Only confirmed handoffs may feed successors.

**Storage choice.** Ten open issues can take one fetch to read and one push to update. Local object and ref work scales with changed issues. A single snapshot branch with one file per issue also supports a single fetch and push and gives whole-batch atomicity, but an unrelated arrival can invalidate the entire batch. The initial design keeps one branch per issue to isolate concurrent submissions and closures.

## The run API

Bind the runner to an issue repo before calling `run start`. The lease key is `{issue_repo, entry_id}`. A second start of `cases/feedback` returns `busy` while its lease is live. Both `cases/report` and `other/feedback` can run independently. There is one reusable runtime ref per entry and no registry of run requests. There are two public lifecycle operations.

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

The holder caches the last confirmed ref OID and serializes renewals, issue publication and release. It can publish the next snapshot against that OID without a preceding fetch. The final push writes an idle snapshot with the revision advanced and generation retained. Keep the entry ref across runs. On a lost reply or conflict, read the current ref. Compare it with the attempted snapshot before deciding whether to retry. A newer generation can never be cleared by an old handle. Stop launching or publishing work once ownership is lost or a renewal cannot be confirmed by the local safe deadline. Reserve a clock-skew margin for expiry decisions. The lease grants one logical owner. A suspended worker can outlive its lease and still affect an external system.

For an uncontended run on an initialized entry, count **one starting read and 2 + H + B pushes** to the issue repo. The two fixed pushes claim and release the slot. H counts heartbeats and B counts nonempty issue batches. Each batch also updates the runtime in that same push. For example, two tasks each publishing once in under five minutes need one lease read and four pushes. Entry configuration, issue reads, source checkouts, external wakes and exceptional recovery are separate costs.

### Checking ownership at `issue push`

A run uses one [`git push --atomic`](https://git-scm.com/docs/git-push) with `--force-with-lease=<ref>:<expected>` for the runtime branch and each affected issue branch. Git can commit all these changes together because they share a destination. A successful publication needs no separate remote ownership check.

1. Check the cached owner, generation, safe lease expiry and run deadline locally. Refuse a different issue destination or a lost lease.
2. Prepare one new parentless runtime snapshot. Advance its revision, keeping the owner, generation, lease expiry and run deadline unchanged. An issue push does not count as a heartbeat. A lease option naming an untouched ref would not protect the batch.
3. Push the runtime revision and the staged changes together. Cache the new runtime OID on success for the next heartbeat, publication or release. Skip readback.
4. On failure, re-read the runtime before retrying. Stop if ownership changed or expired. Resolve any issue conflict before retrying. On a lost reply, an exact match with the unique candidate runtime commit proves the entire atomic batch was accepted, even if someone has since edited an issue. If an uncertain batch cannot be reconciled, stop and leave recovery to a later run.

If the next owner has already claimed the entry, the stale runtime OID causes rejection of every change. A conflict on just one issue also rejects the full batch. A server without atomic push support must fail this operation. Neither a sequence of single-ref API calls nor a preflight read offers this guarantee.

Git compares OIDs. It cannot enforce wall-clock expiry. An in-flight write arriving after expiry but before takeover can still succeed. The guarantee applies to cooperating runners publishing through this path. External archives, unrelated writes and other side effects remain the task's responsibility.

## Recovery with a process-local queue

A crash drops the local queue, its parameters and its attempted-task set. After expiry a caller starts again at the entry. Each task saves the issue state, data reference or input cursor that its workflow needs to recover. For example, if A was reassigned to review before the runner stopped, an intake entry can find outstanding reviews belonging to its flow and queue A again. If B was untouched, it is still at intake. A reporting entry that received a transient file reference needs its caller to submit that reference again or a durable manifest from which to read it. The common runner does not infer work from unrelated entries or guarantee exactly-once external effects. Exact resumption at the interrupted task would require a durable queue checkpoint, with additional writes or storage supplied by the workflow.

## Optional automation in the issue repo

A [lightweight tag](https://git-scm.com/docs/git-tag) is a standard Git ref in `refs/tags/`. Creating, pushing and deleting it requires no GitHub API, new commit or tag object. Git stores the ref. A CI system or a server hook supplies automatic execution. A direct CLI start works without any tag, workflow or hosting service integration.

### Starting through GitHub Actions

Install one workflow file for all entries on the **issue repo's default branch `main`**. GitHub [looks for workflows at the event's commit or ref](https://docs.github.com/en/actions/concepts/workflows-and-actions/workflows#workflow-triggers). The notification tag points to that main commit so the workflow is available without copying it to each issue or runtime branch.

**[Opt-in workflow template](templates/task-inbox.yml), pending GitHub verification**

1. A feedback client publishes issues in the issue repo. A submission that only saves data ends here. Issue branch pushes do not match the notification filter.
2. To wake an entry, a trusted sender obtains the current **issue repo main** commit, using a shallow fetch if needed. Push a new lightweight tag such as `refs/tags/task-inbox/notify/feedback/b7d2f18c` pointing to that commit, create-only. The temporary suffix prevents a leftover tag from blocking a later wake. Return issue and notification results separately. Retry a failed wake independently of the saved issues.
3. Listen for [tag pushes](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#push) matching `task-inbox/notify/*/*`. Ignore deletion events. Restrict tag creation to trusted integrations because GitHub selects the workflow from the tagged commit before any job checks run. Validate the tag shape and entry against the issue repo's main configuration.
4. Attempt cleanup of the temporary tag against its event OID, even if the entry will be busy. Call the same `run start` as a CLI caller in the issue repo. The runner fetches each task's source from the configured **task repo branch** at depth one. All lease and issue writes stay in the issue repo. Waiting for Actions capacity consumes no lease time.

The wake costs one tag creation push, a main fetch if needed and one cleanup push by the job. A sender needs credentials allowed to trigger Actions. [Pushes using the repository's `GITHUB_TOKEN`](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow) normally suppress new workflow runs. The job needs write access to the issue repo for cleanup and runtime operations. Provide read access to a separate private task repo when needed.

The same file accepts [`workflow_dispatch`](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_dispatch) on the issue repo's main with an entry input. The GitHub UI supports manual recovery. Integrations allowed to call the GitHub API can dispatch directly without tags. This remains outside the Git-only core.

An administrator may group automatic and manual Actions jobs by entry with `cancel-in-progress: false` to reduce busy starts. The Git lease also covers cooperating CLI runners. A busy or coalesced wake can leave saved inputs for the next external or manual start. The entry task reads pending work on its next invocation. A task that needs to pick up arrivals during the current run can refresh its inputs in a bounded loop within its own invocation. The common runner adds no polling or wake retries.

Replaying an identical tag push while that tag exists can be a no-op. A wake creates no queued run record and promises no one-to-one delivery. Entry tasks read durable inputs. Internal transitions, issue updates, runtime writes and workflow edits on main do not match the tag filter. There is no schedule.

## Example and future cross-repository steps

The issue repo `cases` enables two entries, `feedback` and `report`, from the task repo `workflows`. A feedback run reads two issues, publishes their new assignments together with its runtime revision and queues `review`. Independently, a report run uses a dataset and queues `render` with a pinned report file. Its only mutable Git state is the `report` lease in `cases`. Neither run writes to `workflows`.

**Initial scope.** The runner executes queued tasks from the run’s originating task repo. Use a qualified task reference for each queue target from the outset. Reject an unsupported external target explicitly while the caller can still revise the step.

**Future extension.** The originating runner could resolve an approved target such as `{task_repo: "report-tools", task_id: "render"}`, fetch that task repo’s configured branch at depth one and pin the revision it executes. The original issue repo retains the entry lease and issue writes. The runner keeps the same queue and run ID. The external repo supplies task source. Starting a separately owned run in another repo would be an explicit start with a separate lifecycle.

## Implementation acceptance checks

- Race two starts for one entry, including initial creation and expired-lease takeover. Only one runner may launch. A live owner returns busy. Another entry can start at the same time.
- Trace runtime operations for three tasks completing without issue publication in under five minutes, including an empty successor list with pending siblings. Expect one initial read, two successful pushes and local intermediate transitions. Simulate a 16-minute model call with successful renewals at minutes 5, 10 and 15. Verify one missed renewal followed by success, then expiry after 15 minutes without a successful update.
- Simulate a lost claim, renewal and release reply. Confirm ambiguous outcomes by reading the single entry ref. Reject late renewals and release from an old generation.
- With a simulated clock, keep an LLM call blocked across successful renewals. Check the 120-minute limit, including an earlier task in the same run, a final capped renewal, cancellation, rejection of late results and takeover by a fresh start.
- Check empty and populated wildcard fetches in a shallow clone, pruning after the last closure, and selective fetch recovery when a branch disappears. Stage creation, repeated edits and deletion, then test an external multi-ref push with partial success, a lost reply and a clean second push.
- Kill a runner after an issue handoff and before the next task. Start fresh at the entry and reconstruct only work discoverable in task-owned durable data. Test a data-only flow with an explicitly resubmitted parameter.
- Test separate and shared repository roles with a read-only source, a depth-one checkout and unchanged main refs. Confirm a data-only run uses one issue repo lease and no issue reads.
- Verify the local pending check across CLI calls, canceled creations, rejected batches and explicit discard. Count zero Git or adapter calls for the check and zero readbacks on successful pushes.
- Race an atomic issue batch against takeover and a competing edit. Check all-or-nothing rejection, cached runtime OID updates, unchanged lease times, no fallback on unsupported transports and refusal to write issues to another repo in a run.
- Verify independent leases for the same entry ID in different issue repos. Reject duplicate entry mappings within one issue repo.
- Use plain Git to create and remove two lightweight tags on the same issue repo main SHA. On GitHub, verify event delivery, a busy start, cleanup failure, deletion filtering, manual dispatch, private task repo access and no starts from main edits or internal operations.
