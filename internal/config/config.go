package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddress       string
	StoreDriver       string
	DatabaseURL       string
	DatabaseMaxConns  int
	RabbitMQEnabled   bool
	RabbitMQURL       string
	RabbitMQExchange  string
	RabbitMQQueue     string
	ConsumerEnabled   bool
	CommandTimeout    time.Duration
	ShutdownTimeout   time.Duration
	OutboxWorkers     int
	OutboxBatchSize   int
	OutboxPoll        time.Duration
	OutboxLease       time.Duration
	OutboxMaxAttempts int
	InboxWorkers      int
	InboxBatchSize    int
	InboxPoll         time.Duration
	InboxLease        time.Duration
	InboxMaxAttempts  int
	OTelStdout        bool
}

func Load() (Config, error) {
	config := Config{
		HTTPAddress:       env("HTTP_ADDRESS", ":8088"),
		StoreDriver:       env("STORE_DRIVER", "memory"),
		DatabaseURL:       env("DATABASE_URL", "postgres://workorder:workorder@127.0.0.1:5433/workorders?sslmode=disable"),
		DatabaseMaxConns:  envInt("DATABASE_MAX_CONNECTIONS", 20),
		RabbitMQEnabled:   envBool("RABBITMQ_ENABLED", false),
		RabbitMQURL:       env("RABBITMQ_URL", "amqp://workorder:workorder@127.0.0.1:5673/"),
		RabbitMQExchange:  env("RABBITMQ_EXCHANGE", "work-order.events"),
		RabbitMQQueue:     env("RABBITMQ_QUEUE", "work-order.notifications"),
		ConsumerEnabled:   envBool("CONSUMER_ENABLED", true),
		CommandTimeout:    envDuration("COMMAND_TIMEOUT", 3*time.Second),
		ShutdownTimeout:   envDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		OutboxWorkers:     envInt("OUTBOX_WORKERS", 4),
		OutboxBatchSize:   envInt("OUTBOX_BATCH_SIZE", 50),
		OutboxPoll:        envDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),
		OutboxLease:       envDuration("OUTBOX_LEASE", 30*time.Second),
		OutboxMaxAttempts: envInt("OUTBOX_MAX_ATTEMPTS", 8),
		InboxWorkers:      envInt("INBOX_WORKERS", 4),
		InboxBatchSize:    envInt("INBOX_BATCH_SIZE", 50),
		InboxPoll:         envDuration("INBOX_POLL_INTERVAL", 500*time.Millisecond),
		InboxLease:        envDuration("INBOX_LEASE", 30*time.Second),
		InboxMaxAttempts:  envInt("INBOX_MAX_ATTEMPTS", 8),
		OTelStdout:        envBool("OTEL_STDOUT", false),
	}
	if config.StoreDriver != "memory" && config.StoreDriver != "postgres" {
		return Config{}, fmt.Errorf("STORE_DRIVER must be memory or postgres")
	}
	if config.DatabaseMaxConns < 1 || config.OutboxWorkers < 1 || config.OutboxBatchSize < 1 ||
		config.OutboxMaxAttempts < 1 || config.InboxWorkers < 1 || config.InboxBatchSize < 1 ||
		config.InboxMaxAttempts < 1 {
		return Config{}, fmt.Errorf("connection, worker, batch and attempt counts must be positive")
	}
	if config.CommandTimeout <= 0 || config.ShutdownTimeout <= 0 || config.OutboxPoll <= 0 ||
		config.OutboxLease <= 0 || config.InboxPoll <= 0 || config.InboxLease <= 0 {
		return Config{}, fmt.Errorf("timeouts, polling intervals and leases must be positive")
	}
	return config, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	value, err := strconv.Atoi(env(name, strconv.Itoa(fallback)))
	if err != nil {
		return fallback
	}
	return value
}

func envBool(name string, fallback bool) bool {
	value, err := strconv.ParseBool(env(name, strconv.FormatBool(fallback)))
	if err != nil {
		return fallback
	}
	return value
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(env(name, fallback.String()))
	if err != nil {
		return fallback
	}
	return value
}
