# Contributing to task-inbox

Use English for code, documentation, issues and pull requests. Use synthetic
examples and remove credentials, personal data and private repository names.
For suspected vulnerabilities, follow the [security policy](SECURITY.md).

## Development setup

Use Python 3.10 or later and Git on Linux, macOS or WSL. The CLI and tests use
the Python standard library. From the root of a source checkout, run the demo
and the test suite.

```sh
python3 examples/two-repos/try.py
python3 -W error::ResourceWarning -m unittest discover -s test -p '*test.py'
```

The tests create temporary Git repositories and worker processes. They do
not need GitHub credentials or a model. See [deployment](docs/deployment.md)
for the optional wheel build and the standalone app.

## Where to make a change

| Area | Files |
| --- | --- |
| CLI and worker requests | [CLI](task_inbox/cli.py), [sessions](task_inbox/session.py) |
| Inbox and conditional writes | [Issues](task_inbox/issues.py), [Git transport](task_inbox/git.py) |
| Entry ownership and execution | [Leases](task_inbox/lease.py), [run state](task_inbox/run.py), [supervisor](task_inbox/runner.py) |
| Examples, packaging and automation | [Demo](examples/two-repos/), [builder](bin/build-release), [workflow template](templates/task-inbox.yml) |

## Before submitting

- Keep the runtime independent of any particular task, account or scheduler.
- Add tests for behavior changes and failure paths. For changes to ownership
  or publication, exercise competing writers using local Git remotes.
- Run the tests above. For documentation changes, check links and run the
  examples you changed.
- Update the [reference](docs/reference.md) and [design](DESIGN.md) when a
  contract changes. Explain the effect on existing repositories and workers
  in the pull request.

Include the expected behavior, a minimal reproduction and your Python and
Git versions in bug reports. Contributions use the [MIT License](LICENSE).
