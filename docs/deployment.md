# Distribution and GitHub Actions

## Run the CLI

From a source checkout, run `python3 bin/task-inbox --version`. If you have
the starter ZIP, extract it and run `python3 try.py` from its root.
See the [two-repository guide](../examples/two-repos/README.md) for setup.

Use the standalone Python application or install the wheel in a dedicated
environment. Both contain the same CLI. No PyPI lookup is needed.

```sh
python3 task-inbox-2.0.0a2.pyz --version

python3 -m venv .venv
.venv/bin/python -m pip install --no-index task_inbox-2.0.0a2-py3-none-any.whl
.venv/bin/task-inbox --version
```

Expected output is `task-inbox 2.0.0a2`.
In the [getting started guide](getting-started.md), replace `bin/task-inbox`
with the installed command or `python3 /absolute/path/to/task-inbox-2.0.0a2.pyz` when using a distribution.

## Build a distribution

Run `python3 bin/build-release` in the source tree for the standalone app,
starter ZIP, workflow template and SHA-256 manifest in `dist/`. The builder
uses only the standard library and includes an explicit list of files.
Add `--wheel` to build the installable Python wheel too. This build option
needs pip, setuptools 77+ and wheel installed in the build environment.
Use `sha256sum -c SHA256SUMS` (or `shasum -a 256 -c SHA256SUMS` on macOS)
in the output directory to check the files against a trusted manifest.

## Optional GitHub Actions setup

Copy [the template](../templates/task-inbox.yml) to
`.github/workflows/task-inbox.yml` on issue repo main. Put the verified
standalone app at `tools/task-inbox.pyz` in that repo, or set the repository
variable `TASK_INBOX_REF` to a reviewed release tag or full commit SHA of
`rsahara/task-inbox` to check out the tool instead. Allow only trusted senders to create
`task-inbox/notify/*/*` tags. The tagged commit determines the workflow
before the job runs. The template needs write access to the issue repo. For
a separate source, configure repository variables `TASK_INBOX_SOURCE_REPO`
(owner/name) and `TASK_INBOX_SOURCE_KEY` (e.g. `defs`). Supply a read-only
`TASK_INBOX_SOURCE_TOKEN` secret for a separate private repository. The
workflow reads the task branch from the same `task_repos` mapping.

External senders can call `notify feedback` after saving their issues. A tag
push made with the repository's `GITHUB_TOKEN` generally suppresses downstream
workflows. The job attempts tag cleanup, then calls the same runner as the CLI.
A failed wake can be retried independently of the issue submission. A busy run
does not reserve another turn. Use manual dispatch to pick up saved inputs if
needed. There is no schedule. Verify trigger delivery and permissions in your
own installation before relying on automation.
