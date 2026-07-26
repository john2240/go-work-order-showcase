package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/john2240/go-work-order-showcase/internal/platform/workerpool"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Config struct {
	Workers        int
	QueueSize      int
	BatchSize      int
	PollInterval   time.Duration
	Lease          time.Duration
	PublishTimeout time.Duration
	MaxAttempts    int
}

type Dispatcher struct {
	store     ports.OutboxStore
	publisher ports.EventPublisher
	metrics   ports.Metrics
	logger    *slog.Logger
	config    Config
	workerID  string
	pool      *workerpool.Pool[ports.OutboxMessage]
}

func New(store ports.OutboxStore, publisher ports.EventPublisher, metrics ports.Metrics, logger *slog.Logger, config Config) *Dispatcher {
	if metrics == nil {
		metrics = ports.NopMetrics{}
	}
	dispatcher := &Dispatcher{
		store: store, publisher: publisher, metrics: metrics, logger: logger,
		config: config, workerID: uuid.NewString(),
	}
	dispatcher.pool = workerpool.New(config.Workers, config.QueueSize, dispatcher.publish)
	return dispatcher
}

func (d *Dispatcher) Run(ctx context.Context) error {
	d.pool.Start(ctx)
	ticker := time.NewTicker(d.config.PollInterval)
	defer ticker.Stop()
	defer d.pool.Close()
	d.logger.Info("outbox dispatcher started", "worker_id", d.workerID, "workers", d.config.Workers)
	for {
		if err := d.dispatch(ctx); err != nil && ctx.Err() == nil {
			d.logger.Error("claim outbox batch", "error", err)
		}
		select {
		case <-ctx.Done():
			d.logger.Info("outbox dispatcher stopping", "worker_id", d.workerID)
			return nil
		case <-ticker.C:
		}
	}
}

func (d *Dispatcher) dispatch(ctx context.Context) error {
	messages, err := d.store.Claim(ctx, d.workerID, d.config.BatchSize, d.config.Lease)
	if err != nil {
		return err
	}
	for _, message := range messages {
		if err := d.pool.Submit(ctx, message); err != nil {
			return err
		}
	}
	d.metrics.SetWorkers(d.pool.Active())
	return nil
}

func (d *Dispatcher) publish(parent context.Context, message ports.OutboxMessage) {
	ctx, cancel := context.WithTimeout(parent, d.config.PublishTimeout)
	defer cancel()
	if err := d.publisher.Publish(ctx, message); err != nil {
		dead := message.Attempts >= d.config.MaxAttempts
		delay := retryDelay(message.Attempts)
		markErr := d.store.MarkFailed(parent, message.ID, d.workerID, truncate(err.Error(), 1000), time.Now().UTC().Add(delay), dead)
		d.metrics.OutboxFailed(message.Type)
		d.logger.Error("publish outbox event", "event_id", message.ID, "event_type", message.Type, "attempt", message.Attempts, "dead", dead, "error", err, "mark_error", markErr)
		return
	}
	if err := d.store.MarkPublished(parent, message.ID, d.workerID, time.Now().UTC()); err != nil {
		d.logger.Error("mark outbox event published", "event_id", message.ID, "error", err)
		return
	}
	d.metrics.OutboxPublished(message.Type)
}

func retryDelay(attempt int) time.Duration {
	seconds := math.Min(300, math.Pow(2, float64(max(attempt-1, 0))))
	return time.Duration(seconds) * time.Second
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	return fmt.Sprintf("%s...", value[:limit-3])
}
