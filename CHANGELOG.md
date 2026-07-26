# Changelog

All notable changes to this project are documented in this file. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases use [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Persistent consumer inbox: deliveries are stored in `inbox_events` with event-ID dedup before ACK, and a dedicated processor handles them with `SKIP LOCKED` leases, exponential backoff, and a dead status

### Planned

- Bounded RabbitMQ publisher channel pool to raise asynchronous event throughput
- OTLP exporter and Outbox lag alert examples

## [0.1.0] - 2026-07-11

### Added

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

[Unreleased]: https://github.com/john2240/go-work-order-showcase/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/john2240/go-work-order-showcase/releases/tag/v0.1.0
