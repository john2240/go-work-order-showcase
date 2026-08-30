# Contributing

Contributions are welcome when they preserve the repository's focus on explicit concurrency and delivery semantics.

## Development Setup

Requirements:

- Go 1.26+
- Docker with Compose v2
- GNU Make

```bash
git clone <repository-url>
cd go-work-order-showcase
go mod download
make test
make compose-up
```

## Before Opening a Pull Request

Run the complete gate:

```bash
make fmt
make check
```

For performance-sensitive changes, run the relevant benchmark or k6 scenario at least three times under the same environment and include before/after numbers.

## Design Expectations

- Keep domain rules independent of HTTP, PostgreSQL, and RabbitMQ packages.
- Preserve the atomic transaction containing business state, idempotency response, and Outbox event.
- Add integration coverage for behavior that depends on database locking or broker semantics.
- Treat event delivery as at-least-once and keep consumers idempotent.
- Avoid unrelated refactors in behavioral fixes.
- Explain consistency and failure-mode tradeoffs in the pull request.

## Commit and Pull Request Style

Use focused commits with imperative subjects, for example:

```text
postgres: prevent duplicate outbox claims
rabbitmq: reconnect publisher after channel closure
```

Pull requests should describe the problem, design choice, verification commands, compatibility impact, and any operational or performance consequences. Link an issue when one exists.

## Reporting Bugs

Use the bug report form and include a minimal reproduction, expected behavior, logs with secrets removed, Go/Docker versions, and the storage mode. Security issues must follow [SECURITY.md](SECURITY.md), not a public issue.
