# Architecture

## Scope

The service isolates the consistency-sensitive core of a work-order workflow. It intentionally excludes authentication, user management, frontend code, and general-purpose admin CRUD so that concurrency and delivery semantics remain reviewable.

## Package Boundaries

| Package | Responsibility |
| --- | --- |
| `internal/domain` | Work-order state machine, invariants, and domain events |
| `internal/application` | Use cases, timeouts, idempotency hashes, and tracing |
| `internal/ports` | Storage, publisher, and metrics contracts |
| `internal/adapters/postgres` | Transactions, compare-and-swap updates, and Outbox leases |
| `internal/adapters/rabbitmq` | Publisher confirms, reconnect, consumer ACK/retry/DLQ |
| `internal/outbox` | Polling, worker dispatch, retry policy, and publication state |
| `internal/inbox` | Consumer-side dedup, inbox persistence, and processing with leases |
| `internal/transport/httpapi` | HTTP contract, ETag/If-Match, errors, metrics endpoint |

Domain and application packages do not import infrastructure adapters. The in-memory adapter exists for deterministic unit tests; production semantics are verified separately against real containers.

## Command Transaction

Each mutating request follows one PostgreSQL transaction:

```text
reserve idempotency key
        |
read current aggregate
        |
apply domain command
        |
UPDATE ... WHERE id = $id AND version = $expected
        |
insert Outbox event
        |
persist idempotent response
        |
commit
```

If any step fails, all writes roll back. A successful HTTP response therefore means the business state and durable event intent are committed together; it does not mean RabbitMQ has already delivered the event.

## Invariants

1. A command can only perform a transition allowed by the domain state machine.
2. Every successful mutation increments the aggregate version exactly once.
3. A compare-and-swap update must affect exactly one row; zero rows is a version conflict.
4. Reusing an idempotency key with a different request hash is rejected.
5. One aggregate version produces at most one Outbox event.
6. An Outbox lease can only be completed by the worker that owns it.
7. An event is marked published only after a positive RabbitMQ publisher confirm.

## Delivery Semantics

The system provides at-least-once delivery. A process can fail after RabbitMQ accepted a message but before PostgreSQL recorded `published`; the event will then be sent again after lease recovery. Consumers must deduplicate by event ID.

The bundled consumer implements this with a persistent inbox: each delivery is inserted into `inbox_events` with `ON CONFLICT (id) DO NOTHING` before it is acknowledged, so redeliveries are absorbed by the primary key. A separate inbox processor claims stored events with `FOR UPDATE SKIP LOCKED` leases and retries with exponential backoff, mirroring the Outbox dispatcher on the consume side. Because processing and `MarkProcessed` are not atomic, the processor handler itself must stay idempotent per event ID.

Exactly-once delivery is not claimed because it cannot be guaranteed across PostgreSQL and RabbitMQ without moving the atomicity boundary or introducing a coordinated protocol; the inbox provides exactly-once processing effects only for handlers that respect the idempotency contract.

## Failure Handling

| Failure | Behavior |
| --- | --- |
| Concurrent aggregate update | Loser receives version conflict; no partial writes |
| Command timeout | Transaction is canceled through context |
| Publisher error | Event returns to pending with exponential backoff |
| Dispatcher crash after claim | Another worker takes over after lease expiration |
| RabbitMQ connection loss | Publisher invalidates the channel and reconnects on retry |
| Consumer handler failure | Local bounded retries, then NACK to DLQ |
| SIGTERM/SIGINT | HTTP stops accepting work and components wait for shutdown |

Automated evidence for these paths is listed in [RELIABILITY.md](RELIABILITY.md).

## Known Capacity Boundary

The current publisher serializes confirms through one AMQP channel. This simplifies confirmation correlation but limits sustained event publication to roughly 100 events/s in the recorded environment. HTTP transactions can exceed that rate and create a temporary Outbox backlog.

The next scaling step is a bounded publisher channel pool with per-channel confirmation ordering, accompanied by Outbox age and depth SLOs. Increasing HTTP workers alone would increase lag rather than solve it.
