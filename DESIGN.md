# task-inbox v2 · Git-backed issue tracking

**Design proposal.** A repository has one inbox containing all its open issues. Each issue has its own branch. Tasks work on the same issue in turn. A handoff publishes the current task’s result, the new workflow state, and the next assignee in one update to that branch. The runner uses the assignee to build its queue.

## One issue from intake to closure

Suppose two feedback reports arrive, A and B. These are short display names for two different issue IDs.

| Step | Issue A | Issue B | Runner action |
| --- | --- | --- | --- |
| External submission | `submitted / intake` | `submitted / intake` | An external wake starts the runner. The configured entry task receives `issues=[A, B]` if both are present at capture. |
| Intake finishes | `needs_review / review` and a summary | `needs_review / review` and a summary | Intake requests `queue(review, issues=[A, B])`. The runner invokes review once with the two issue references. |
| Review finishes | `verified / archive` and the decision | `needs_details / null` and a question | Review queues archive for A and parks B. B stays visible in the inbox. |
| Archive finishes | Branch deleted | Still parked | The archive task saves and verifies its chosen record before deleting A’s branch. An external reply to B can return B to intake. |

The slash in the table separates the issue’s workflow state and assignee. A routing task is an ordinary assignee that reads the issue, chooses the next task, and queues it. The repository chooses the states, routing rules and whether to use such a task.

## Git layout and identity

| Ref | What it stores |
| --- | --- |
| `main` | LLM instructions, scripts, environment requirements, available tasks and their priorities, exactly one entry task, and the optional shared Actions workflow |
| `issues/<issue-id>` | One open issue. Each update points the branch at a new commit with no parent. The inbox is the collection of these refs. |
| `task-inbox/runtime` | One repository-wide execution slot, owner, generation, current task run, heartbeat deadline and pause settings |
| `task-inbox/notify` | Optional Actions wake ref containing a wake revision and the shared workflow file |

Use **`issues/<issue-id>`**. The submitter tool generates a lowercase UUIDv4 once per new issue. For example, `issues/8b3f2fe4-8db7-43e8-8327-e9350328876c` keeps the same name when intake assigns it to review. Including the current task in the branch name would require a rename at every handoff. A creation-task prefix would stay valid but would add little when all submissions enter through one task. IDs identify issues throughout their lifetime. Two identical reports can receive different IDs, and an LLM can produce a different result on retry. Closed IDs are never reused for new issues.

Each issue tree contains `issue.json`. The ref suffix is the canonical ID. Required fields are a schema version, a monotonically increasing revision, a title, a workflow-defined state, and a single assignee (task ID or null). The description and task-owned data may include feedback, a work request, a question, a result, or a pinned reference into a separate data repository. After intake, an issue can contain the following document.

```json
{
  "schema": 1,
  "revision": 2,
  "title": "Clarify the export instructions",
  "state": "needs_review",
  "assignee": "review",
  "data": { "summary": "The instructions omit the final confirmation step." }
}
```

Any task can read an issue. The state machine defines who may update it at a given step. The shared tool supplies the conditional Git write. The workflow owner decides which transitions are legal and how to resolve competing edits. A non-null assignee means that task has work pending. A null assignee parks the open issue until a later update makes it runnable. There is no separate inbox item, signal, subscription or acknowledgement.

## Task and runner interface

These signatures describe the proposed API.

| Operation | Contract |
| --- | --- |
| `issue submit(title, data)` | Allocate an issue ID, set the initial state and configured entry assignee, and create the issue branch. For a reply to an existing issue, submit its ID and expected tip, preserve the existing data and return it to entry using the workflow’s intake transition. |
| `issue list()` / `issue get(id)` | List the live issue refs or read one issue and its tip. All tasks see the same inbox. |
| `issue update(id, expected, changes)` | Publish a checkpoint against the version read. A successful checkpoint keeps the current assignment and supplies the expected tip for finish. Tasks can keep their result and handoff together by staging their changes for finish. |
| `queue(next_task, issues=[...])` | At finish, apply each selected issue’s staged result/state and set its assignee to the named task. The call stages the request. A successful per-issue finish push makes it durable. |
| `park(issue)` / `close(issue)` | At finish, publish the staged changes with a null assignee, or delete the expected branch after the task has verified any required archive. |
| `run start`, `heartbeat`, `run finish`, `status`, `pause / resume` | Reserve, renew and release the common execution slot, report its status, or suspend new admission. |

A task receives `issues=[id, ...]` as an invocation parameter. Before launch the runner resolves the current refs, captures the documents and tip OIDs, and drops and reports issues that were deleted or reassigned. The worker can read other issues as context. An explicit queue list selects a subset of the current batch. Omitting the list selects the entire current batch. An empty list schedules nothing. A finish may send disjoint subsets to different tasks. Reject conflicting dispositions for the same issue before publishing. An untouched or failed issue keeps its current assignment.

**The durable queue is the assignment on each open issue.** The runner groups assigned issues by task in memory. A task returns normally after preparing its result and requesting its dispositions. The runner then publishes the transitions. Only confirmed issues enter the next task’s parameter list. A crash before the push leaves the old assignee in place. A crash after the push leaves the next assignee visible to a fresh runner, even if the in-memory queue was never updated.

A batch is a convenience for processing issues together. Each issue handoff is atomic. If A was handed off when publishing B failed, A belongs to the next task and B is evaluated from its current tip. Report per-issue outcomes. On a lost reply, re-read before doing more work. A matching candidate confirms success. A changed tip requires evaluating the current issue. When the issue has already advanced or closed, never put an old result back. A caller that needs an inseparable group would need an additional transaction contract.

## Execution and scheduling

1. Take the shared Git slot before starting any task. A live owner returns busy. An expired slot can be claimed by a new generation. Use a bounded wait for an external wake that finds another runner active.
2. On an external wake, run the one configured entry task first if it has eligible submitted issues. Capture its currently assigned issues together. When multiple wakes coalesce, scan the inbox. A restart or manual wake also picks up assignments left at downstream stages.
3. After each finish, collect eligible assignments and queue one candidate per task. Pick the lowest numeric priority, then the order the task first entered this invocation’s list. New issues for a queued task keep its position. At a cold scan, order simultaneously discovered candidates by task ID. An exact arrival order across independent refs is unavailable. An executor skips paused or unsupported tasks and reports their pending issues.
4. Pin the latest fetched source `main` in a clean depth-one checkout at each task start. Pass only the captured issue list for that invocation. The runner attempts a task at most once per invocation, including failures. Work routed back to an attempted task remains assigned for the next external or manual wake.
5. Send heartbeats during a task and bounded finish work. Proposed defaults remain 60 seconds between renewals and 300 seconds until expiry. Between tasks use a time-limited reservation. Renew and finish against the recorded owner, generation and run ID. Stop starting writes after losing the slot. Finish releases the slot when no eligible work remains.

The slot orders cooperating runners. A suspended process can resume after expiry. Conditional issue writes protect a changed tip, and a slot check cannot by itself fence every issue write or external side effect across repositories. Tasks own their state-machine discipline, archive semantics and any necessary protection for external effects.

## Branch operations and archive

List open issues with `git ls-remote --heads <remote> 'refs/heads/issues/*'`. Fetch an explicit ref at `--depth=1`, edit the tree and build a root snapshot with `git commit-tree` without a parent. Use the following equivalent Git operations. Here `REF` is a full branch ref, `OLD` is the tip read and `NEW` is the candidate root commit.

| Operation | Git publication |
| --- | --- |
| Create only if absent | `git push --force-with-lease="$REF:" origin "$NEW:$REF"` |
| Update only the version read | `git push --force-with-lease="$REF:$OLD" origin "$NEW:$REF"` |
| Delete only the version archived | `git push --force-with-lease="$REF:$OLD" origin ":$REF"` |

On conflict, report the issue and current tip for the task to reconsider. A transport backed by a host API must preserve these preconditions. Runtime updates also replace root snapshots. Each live state ref has one reachable commit, and execution adds zero commits to source main. On a large inbox, list refs once per scan and reuse parsed documents for unchanged OIDs. A cold recovery reads the current documents to rebuild assignments.

Intermediate task completion hands off or parks an issue. Only terminal completion deletes its branch. The final task chooses whether and what to archive, where to put it, and how to verify a successful save. If saving a required archive fails, leave the issue open. If the archive exists and deletion fails, recheck the archive and issue tip. A changed issue requires a fresh decision. Confirm a lost delete reply by reading the remote ref. A successful query showing absence completes closure. Git host garbage collection is separate from logical closure. Task-inbox keeps no closed-issue ledger or business history.

## GitHub Actions opt-in

Install one workflow definition for all tasks. Keep its source on main and the same file on the trusted `task-inbox/notify` snapshot. Listen for pushes to that ref and for manual dispatch. The job checks out main at depth one, acquires the slot, and runs the shared runner. There is no schedule.

For this integration, an **external issue push** is the public `issue submit` operation. It uses one `git push --atomic` with two conditional ref updates on the same remote, publishing the new or revised issue together with a wake. The wake snapshot carries a fresh value per submission as well as an increasing revision. Concurrent writers preparing the same next revision therefore produce distinct wake commits. The wake requests a scan, so a single surviving workflow run can pick up several submissions. On a wake-ref conflict, refresh it and retry the same submission only while its issue precondition still holds. On a lost reply, inspect the issue before considering any retry. If delivery is uncertain, report it and allow a wake-only repair or a manual scan. Do not recreate a possibly closed issue.

With Actions disabled, submission requires only the issue ref. With Actions enabled, a raw push of only `issues/<id>` saves the issue and can be discovered on the next scan. Automatic launch requires the paired wake update. This keeps ordinary runner-internal updates, handoffs and issue deletions from triggering another workflow, including for runners outside Actions. Require atomic-push capability for the paired integration and report configuration errors before use. Use a trusted wake credential that can trigger Actions. Pushes made with the workflow’s usual `GITHUB_TOKEN` generally suppress a new push-triggered run. Protect main and permit the necessary conditional force updates and deletions on state refs. Coalesce pending automatic runs without cancelling the running job. If Actions never delivers a wake or waiting for the Git slot times out, saved assignments remain available for the next external wake or manual dispatch.

## Implementation acceptance checks

- Two shallow clients create distinct issues with identical text. Reassign one without a rename, reject an edit and deletion against its old tip, and check that the other issue and main retain their OIDs.
- With two issues and one next task, verify a single invocation with both IDs. Kill the runner before the first handoff, between the two issue pushes, and after both pushes but before another task starts. Rebuild from refs and verify the remaining owners and lists in each case.
- Verify split batches, parking, an issue reassigned or deleted before launch, a routing loop, and entry-first processing of coalesced submissions. Confirm priority and once-per-runner execution.
- Fail archive persistence, then fail deletion after a successful archive. A newer revision must survive a stale delete. Verify retry after an ambiguous push or delete without recreating a closed issue.
- Check heartbeat expiry, takeover, rejected stale runtime writes and release. Exercise separate task data storage and a fresh source-main checkout per task.
- Verify the paired external push on the selected host, Actions permissions and workflow delivery, overlap with a running runner, manual recovery and zero workflow starts from internal issue edits or closure. No v1 data migration is required.
