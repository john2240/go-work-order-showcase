# Changelog

All notable changes to this project are documented in this file. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases use [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Persistent consumer inbox: deliveries are stored in `inbox_events` with event-ID dedup before ACK, and a dedicated processor handles them with `SKIP LOCKED` leases, exponential backoff, and a dead status
- Work-order state machine and optimistic concurrency control
- Idempotent command handling
- PostgreSQL transactional Outbox with lease recovery and retries
- RabbitMQ publisher confirms, reconnect, manual ACK, retries, and DLQ
- Generic bounded worker pool
- Prometheus metrics and OpenTelemetry tracing
- Unit, race, HTTP, and Testcontainers integration tests
- k6 scenarios with recorded performance baselines
- 3000-VU low-frequency online-user scenario with server and generator monitoring
- Docker Compose development environment

### Changed

- Validate UUIDs, request limits, required actors, and positive runtime configuration before reaching infrastructure adapters
- Upgrade the supported build toolchain to Go 1.26 and update vulnerable PostgreSQL, OpenTelemetry, and `x/text` dependencies

### Planned

- Bounded RabbitMQ publisher channel pool to raise asynchronous event throughput
- OTLP exporter and Outbox lag alert examples

[Unreleased]: https://github.com/john2240/go-work-order-showcase/commits/main
