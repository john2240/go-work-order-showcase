# Go Work Order Showcase

[简体中文](README.md) | English

A focused Go service that demonstrates concurrency control, transactional messaging, and production-oriented failure handling through a work-order domain.


## What It Demonstrates

- Explicit state machine: `pending -> assigned -> accepted -> processing -> completed -> reviewed`
- Optimistic concurrency using an aggregate version and compare-and-swap update
- Idempotent commands based on `Idempotency-Key` and request hashes
- Atomic PostgreSQL transactions for business state, idempotency result, and Outbox event
- Transactional Outbox with `FOR UPDATE SKIP LOCKED`, leases, retries, and dead state
- RabbitMQ publisher confirms, mandatory returns, manual ACK, retries, and DLQ
- Bounded generic worker pools, context cancellation, timeouts, and graceful shutdown
- Prometheus metrics, structured logs, and OpenTelemetry spans
- Race-tested unit tests and Testcontainers integration tests

## Evidence

- [Architecture and invariants](docs/ARCHITECTURE.md)
- [Performance baseline and bottleneck analysis](docs/PERFORMANCE.md)
- [Failure recovery matrix](docs/RELIABILITY.md)
- [Raw benchmark and k6 summaries](performance/results)
- [Continuous integration](.github/workflows/ci.yml)

Measured on a 4-vCPU DigitalOcean Regular host:

| Scenario | Throughput | P95 | P99 | Error rate |
| --- | ---: | ---: | ---: | ---: |
| Create work order | 99.96 req/s | 16.89 ms | 54.96 ms | 0% |
| 20-VU, six-command lifecycle | 444.97 HTTP req/s | 79.94 ms | 106.99 ms | 0% |
| 3000-VU, low-frequency online users | 229.41 req/s overall | 60.99 ms | 82.96 ms | 0% |

The 3000-VU workload ramps to 3000 online users, holds for five minutes, and generates one operation per user every 5-15 seconds with a 95/5 read/write mix. It demonstrates low-frequency online usage, not 3000 requests arriving at the same instant. These results are reproducible baselines, not production capacity claims. See the performance report for environment details and the Outbox bottleneck analysis.

## Architecture

```text
HTTP API
   |
Application Service ---- Domain State Machine
   |
   +---- PostgreSQL transaction
           |-- work_orders
           |-- idempotency_keys
           `-- outbox_events
                     |
              Outbox Dispatcher
                     |
               Worker Pool
                     |
          RabbitMQ Publisher Confirm
                     |
          Consumer Workers -> ACK / DLQ
```

The dependency direction is `domain -> application/ports -> adapters/transport`. PostgreSQL and RabbitMQ are adapters around a domain that can be tested without infrastructure.

## Quick Start

Requirements:

- Go 1.26 or later
- Docker with Compose v2 for integration tests and the complete stack

Run without external dependencies:

```bash
make test
make run
curl http://127.0.0.1:8088/readyz
```

Run PostgreSQL 18, RabbitMQ 4.1, migrations, and the service:

```bash
make compose-up
curl http://127.0.0.1:8088/readyz
docker compose exec app work-order --version
```

Endpoints:

- API and metrics: `http://127.0.0.1:8088`
- RabbitMQ Management: `http://127.0.0.1:15673`
- PostgreSQL: `127.0.0.1:5433`

The local RabbitMQ credentials are `workorder/workorder`. See [configuration reference](docs/CONFIGURATION.md) before using a non-local environment.

## Verification

```bash
make test          # unit and HTTP tests
make race          # Go race detector
make integration   # real PostgreSQL and RabbitMQ fault tests
make benchmark     # core microbenchmarks
make check         # complete local quality gate
```

The integration suite verifies transaction rollback, concurrent assignment, `SKIP LOCKED`, expired lease recovery, Outbox retry, DLQ routing, and publisher reconnection after a RabbitMQ network interruption.

## API

Create a work order:

```bash
curl -i -X POST http://127.0.0.1:8088/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: create-demo-1' \
  -d '{"applicant_id":"11111111-1111-1111-1111-111111111111","title":"Export declaration review"}'
```

Mutation responses include an `ETag` containing the aggregate version. Send that version through `If-Match` for the next command. The complete contract is documented in [OpenAPI](api/openapi.yaml).

## Contributing and Security

Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request. Follow the [Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately according to [SECURITY.md](SECURITY.md).

For usage questions, see [SUPPORT.md](SUPPORT.md). Before the first public push, complete the repository and security checks in the [publishing checklist](docs/PUBLISHING.md).

Licensed under the [MIT License](LICENSE).
