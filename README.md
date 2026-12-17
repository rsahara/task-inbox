# task-inbox

Run a queue of tasks against a Git-backed inbox. A task can pick up an issue,
record a result and pass it to the next task. The issue keeps its ID throughout
the handoff. You can start a run from the command line, a scheduler or GitHub Actions.

**Alpha 2 · `2.0.0a2`**. Start with a fresh inbox and synthetic data. The Git
layout and worker contract may change before a stable release. This version
does not import data from the [previous implementation](https://github.com/rsahara/task-inbox/tree/legacy-main).

## Quick start

You need Git and Python 3.10 or later on Linux, macOS or WSL. From a checkout
of this repository, run the local example with no extra packages or credentials.

```sh
python3 examples/two-repos/try.py
```

The demo creates two temporary Git repositories and submits one feedback
issue. Look for `open -> ready -> reviewed` and `Both main branches unchanged`.
To inspect the files afterwards, pass a new directory name as the last argument.

## How it works

```mermaid
flowchart LR
    A["Start feedback"] --> B["Acquire entry lease"]
    B --> C["Intake"]
    C -->|"Publish and queue"| D["Review"]
    D --> E["Release lease"]
    C -->|"ready"| I[("Issue inbox")]
    D -->|"reviewed"| I
```

| Where | What it holds |
| --- | --- |
| Task repo | `tasks.json`, worker scripts and task priorities on the configured branch |
| Issue repo | `task-inbox.json` on `main`, open issues on `issues/*` and entry leases on `task-inbox/runtime/*` |
| Runner | A local queue and the edits each task stages before publishing |

One repository can serve both roles. A run leaves both `main` branches unchanged.
When a worker publishes, the runner updates the selected issues and its lease
revision in one atomic Git push. Published work survives a restart. The queue
is local, so design the entry task to pick up unfinished issues on the next run.

Run only trusted worker code. Each worker runs with the caller's permissions.

## Documentation

| Goal | Guide |
| --- | --- |
| Configure one repository and run a handoff | [Getting started](docs/getting-started.md) |
| Keep task definitions separate from the inbox | [Two-repository example](examples/two-repos/README.md) |
| Use the CLI or write a worker | [Commands and worker contract](docs/reference.md) |
| Install the CLI or set up optional automation | [Distribution and GitHub Actions](docs/deployment.md) |
| Understand leases, retries and storage | [Design and recovery](DESIGN.md) |
| Run tests or propose changes | [Contributing](CONTRIBUTING.md) |
| Report a vulnerability | [Security policy](SECURITY.md) |

## License

[MIT](LICENSE)
