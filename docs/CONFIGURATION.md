# Configuration

Configuration is read from environment variables. Malformed numeric or duration values fall back to defaults. Parsed connection, worker, batch, attempt, timeout, polling, and lease values must be positive or startup fails; deployment systems should still validate their rendered environment before starting the process.

| Variable | Default | Description |
| --- | --- | --- |
| `HTTP_ADDRESS` | `:8088` | HTTP listen address |
| `STORE_DRIVER` | `memory` | `memory` or `postgres` |
| `DATABASE_URL` | local development URL | PostgreSQL connection string |
| `DATABASE_MAX_CONNECTIONS` | `20` | pgx pool maximum connections |
| `RABBITMQ_ENABLED` | `false` | Enable AMQP publisher |
| `RABBITMQ_URL` | local development URL | AMQP connection string |
| `RABBITMQ_EXCHANGE` | `work-order.events` | Durable topic exchange |
| `RABBITMQ_QUEUE` | `work-order.notifications` | Consumer queue |
| `CONSUMER_ENABLED` | `true` | Start the demonstration consumer when RabbitMQ is enabled |
| `COMMAND_TIMEOUT` | `3s` | Application and handler operation timeout |
| `SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown deadline |
| `OUTBOX_WORKERS` | `4` | Concurrent Outbox workers |
| `OUTBOX_BATCH_SIZE` | `50` | Maximum events claimed per poll |
| `OUTBOX_POLL_INTERVAL` | `500ms` | Polling interval |
| `OUTBOX_LEASE` | `30s` | Claim ownership duration before recovery |
| `OUTBOX_MAX_ATTEMPTS` | `8` | Attempts before marking an event dead |
| `INBOX_WORKERS` | `4` | Concurrent inbox processor workers |
| `INBOX_BATCH_SIZE` | `50` | Maximum inbox events claimed per poll |
| `INBOX_POLL_INTERVAL` | `500ms` | Inbox polling interval |
| `INBOX_LEASE` | `30s` | Inbox claim ownership duration before recovery |
| `INBOX_MAX_ATTEMPTS` | `8` | Attempts before marking an inbox event dead |
| `OTEL_STDOUT` | `false` | Export formatted traces to stdout |

## Local Compose Credentials

The Compose defaults are deliberately simple and must not be used outside local development:

```dotenv
POSTGRES_PASSWORD=workorder
RABBITMQ_DEFAULT_PASS=workorder
```

Override them in an untracked `.env` file. Do not commit real connection strings. Compose publishes API, PostgreSQL, RabbitMQ, and management ports only on `127.0.0.1` by default.

## Production Checklist

- Use a secret manager rather than plain environment files.
- Require TLS for PostgreSQL and AMQP connections.
- Do not expose database or message-broker ports publicly.
- Size `DATABASE_MAX_CONNECTIONS` against the database connection limit across all replicas.
- Set Outbox depth, oldest pending age, dead events, command latency, and error-rate alerts.
- Export traces through an OTLP Collector instead of stdout.
- Run schema migrations as a separate deployment step.
- Add authentication and authorization at the API boundary; this showcase intentionally has none.
