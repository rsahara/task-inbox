# Security policy

## Reporting a vulnerability

Use **Report a vulnerability** in the repository's
[Security tab](https://github.com/rsahara/task-inbox/security) when available.
If private reporting is unavailable, open an issue asking only for a private
contact channel. Keep technical details, credentials and issue contents out
of public reports.

In the private report, include the affected commit or version, environment,
expected behavior and observed impact. Use synthetic data to reproduce the
problem and redact secrets from logs and attachments.

## Scope

Security fixes target the current default branch. Older snapshots and
downstream copies have no separate backport commitment.

The runner executes trusted task commands with the permissions of the host
process. It does not sandbox workers. Restrict who can edit task sources,
entry configuration and notification tags. Treat incoming issue text and
data as untrusted input.

Conditional Git updates protect published issue and lease state. An expired
lease cannot stop a detached process or undo an external action. Integrations
must reconcile their own external effects. See [ownership and recovery](DESIGN.md)
and the [worker contract](docs/reference.md).
