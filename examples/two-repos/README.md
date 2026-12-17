# Try task-inbox with two Git repositories

Use Python 3.10+ and Git on Linux, macOS or WSL. The demo is self-contained.
It uses synthetic feedback and does not contact GitHub or call a model.

## Local trial

In the extracted starter folder run:

```sh
python3 try.py
```

The demo creates two temporary repositories, publishes one issue and runs
`intake` and `review`. Look for `open -> ready -> reviewed` and
`Both main branches unchanged`. To keep the repositories for inspection,
pass a new directory name, e.g. `python3 try.py sandbox`. This creates
the dedicated clones `sandbox/cases` and `sandbox/defs`. The demo's sample
Git identity applies only during the demo. Configure your own Git identity
for subsequent writes. Run from the source tree with
`python3 examples/two-repos/try.py` if you do not have the starter ZIP.

## Set up two real repos

Choose new, disposable repositories. Only run sources you trust. Copy **the
contents** of each directory into the corresponding repository root and
commit the initial setup to each main branch.

| Folder | Destination | Files |
| --- | --- | --- |
| `task-repo/` | Task repo, logical key `defs` | `tasks.json`, `intake.py`, `review.py` |
| `issue-repo/` | Issue repo, logical key `cases` | `task-inbox.json` |

The keys are local names. The real Git repositories may have any names.
The two sample tasks only process unassigned open cases and cases already
assigned to the sample reviewer. Use a fresh inbox. They keep the reviewed
issues open so you can inspect the results.

Use dedicated clean clones with an `origin` remote. The runner checks out
the configured task branch at its fetched SHA. The default is `main`. To
use a different source branch, add `"task_repos": {"defs": {"branch": "release/next"}}`
to the top level of `task-inbox.json` on issue repo main and put the task
files on the corresponding branch. The issue remote must support atomic
pushes and permit conditional updates to `issues/*` and `task-inbox/runtime/*`.
From the starter directory, substitute your local paths:

```sh
cases=/path/to/issue-clone
defs=/path/to/task-clone
python3 task-inbox.pyz --repo "$cases" issue create "First trial"
python3 task-inbox.pyz --repo "$cases" issue push
python3 task-inbox.pyz --repo "$cases" run start feedback --source "defs=$defs"
python3 task-inbox.pyz --repo "$cases" issue list --refresh
```

## Optional GitHub Actions

1. Copy the starter's `task-inbox.pyz` to `tools/task-inbox.pyz` in the issue
   repo and `task-inbox.yml` to `.github/workflows/task-inbox.yml`. Commit them
   to issue repo main. The workflow uses this exact app by default.
2. Set issue repo Actions variables `TASK_INBOX_SOURCE_REPO` to the task repo's
   full `owner/name` and `TASK_INBOX_SOURCE_KEY` to `defs`. For a private task
   repo set the secret `TASK_INBOX_SOURCE_TOKEN` to a read-only access token
   scoped to that repo. The job needs write access to the issue repo.
3. Allow only trusted integrations to create notification tags. After saving
   an issue, use manual dispatch with entry `feedback` on main or run
   `python3 task-inbox.pyz --repo "$cases" notify feedback` from outside
   the runner with credentials that can trigger Actions. Check the job's log.
   Skip the local run start if testing automatic launch for the same issue.

The standalone CLI also works without Actions. No workflow is installed by
running the demo. Keep the old artifact to roll back a trial and use a fresh
inbox for incompatible versions.
