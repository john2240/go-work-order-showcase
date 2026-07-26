package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/john2240/go-work-order-showcase/internal/adapters/logpublisher"
	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
	pgstore "github.com/john2240/go-work-order-showcase/internal/adapters/postgres"
	"github.com/john2240/go-work-order-showcase/internal/adapters/rabbitmq"
	"github.com/john2240/go-work-order-showcase/internal/application"
	"github.com/john2240/go-work-order-showcase/internal/config"
	"github.com/john2240/go-work-order-showcase/internal/inbox"
	"github.com/john2240/go-work-order-showcase/internal/observability"
	"github.com/john2240/go-work-order-showcase/internal/outbox"
	"github.com/john2240/go-work-order-showcase/internal/ports"
	"github.com/john2240/go-work-order-showcase/internal/transport/httpapi"
)

var (
	version   = "dev"
	commit    = "none"
	buildDate = "unknown"
)

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Printf("go-work-order-showcase %s (commit=%s, built=%s)\n", version, commit, buildDate)
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	config, err := config.Load()
	if err != nil {
		return err
	}
	root, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	shutdownTracer, err := observability.InitTracer(root, "go-work-order-showcase", config.OTelStdout, os.Stdout)
	if err != nil {
		return err
	}
	defer func() { _ = shutdownTracer(context.Background()) }()

	registry := prometheus.NewRegistry()
	metrics := observability.NewMetrics(registry)
	orderStore, outboxStore, inboxStore, closeStore, err := buildStore(root, config)
	if err != nil {
		return err
	}
	defer closeStore()
	publisher, err := retry(root, 10, 500*time.Millisecond, func() (ports.EventPublisher, error) {
		return buildPublisher(config, logger)
	})
	if err != nil {
		return err
	}
	defer func() { _ = publisher.Close() }()

	service := application.NewService(orderStore, metrics, config.CommandTimeout)
	httpServer := &http.Server{
		Addr:              config.HTTPAddress,
		Handler:           httpapi.New(service, logger, registry),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	dispatcher := outbox.New(outboxStore, publisher, metrics, logger, outbox.Config{
		Workers: config.OutboxWorkers, QueueSize: config.OutboxBatchSize * 2,
		BatchSize: config.OutboxBatchSize, PollInterval: config.OutboxPoll,
		Lease: config.OutboxLease, PublishTimeout: config.CommandTimeout,
		MaxAttempts: config.OutboxMaxAttempts,
	})

	ctx, cancel := context.WithCancel(root)
	defer cancel()
	errCh := make(chan error, 4)
	var wg sync.WaitGroup
	start := func(name string, function func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := function(); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}
	start("http server", func() error {
		logger.Info("http server started", "address", config.HTTPAddress, "store", config.StoreDriver)
		return httpServer.ListenAndServe()
	})
	start("outbox dispatcher", func() error { return dispatcher.Run(ctx) })

	var consumer *rabbitmq.Consumer
	if config.RabbitMQEnabled && config.ConsumerEnabled {
		processor := inbox.New(inboxStore, func(_ context.Context, message ports.InboxMessage) error {
			logger.Info("processed work-order event", "event_id", message.ID, "event_type", message.Type)
			return nil
		}, metrics, logger, inbox.Config{
			Workers: config.InboxWorkers, QueueSize: config.InboxBatchSize * 2,
			BatchSize: config.InboxBatchSize, PollInterval: config.InboxPoll,
			Lease: config.InboxLease, HandleTimeout: config.CommandTimeout,
			MaxAttempts: config.InboxMaxAttempts,
		})
		start("inbox processor", func() error { return processor.Run(ctx) })
		consumer, err = retry(root, 10, 500*time.Millisecond, func() (*rabbitmq.Consumer, error) {
			return rabbitmq.NewConsumer(rabbitmq.ConsumerConfig{
				URL: config.RabbitMQURL, Exchange: config.RabbitMQExchange, Queue: config.RabbitMQQueue,
				ConsumerTag: "work-order-showcase", Workers: 4, QueueSize: 64,
				HandlerTimeout: config.CommandTimeout, MaxRetries: 3,
			}, inbox.EnqueueHandler(inboxStore, metrics, logger), logger)
		})
		if err != nil {
			return err
		}
		defer func() { _ = consumer.Close() }()
		start("rabbitmq consumer", func() error { return consumer.Run(ctx) })
	}

	select {
	case <-root.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("component failed", "error", err)
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), config.ShutdownTimeout)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown http server", "error", err)
	}
	cancel()
	wg.Wait()
	return nil
}

func retry[T any](ctx context.Context, attempts int, delay time.Duration, build func() (T, error)) (T, error) {
	var zero T
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		value, buildErr := build()
		if buildErr == nil {
			return value, nil
		}
		err = buildErr
		if attempt == attempts {
			break
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(delay):
		}
	}
	return zero, fmt.Errorf("dependency unavailable after %d attempts: %w", attempts, err)
}

func buildStore(ctx context.Context, config config.Config) (ports.OrderStore, ports.OutboxStore, ports.InboxStore, func(), error) {
	if config.StoreDriver == "memory" {
		store := memory.New()
		return store, store, store, func() {}, nil
	}
	store, err := pgstore.New(ctx, config.DatabaseURL, int32(config.DatabaseMaxConns))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return store, store, store, store.Close, nil
}

func buildPublisher(config config.Config, logger *slog.Logger) (ports.EventPublisher, error) {
	if !config.RabbitMQEnabled {
		return logpublisher.New(logger), nil
	}
	return rabbitmq.NewPublisher(config.RabbitMQURL, config.RabbitMQExchange)
}
