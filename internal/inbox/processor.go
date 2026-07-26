package inbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/john2240/go-work-order-showcase/internal/platform/workerpool"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

// Handler must be idempotent per event ID: lease recovery re-delivers an event
// to another worker when a crash happens between handling and MarkProcessed.
type Handler func(context.Context, ports.InboxMessage) error

type Config struct {
	Workers       int
	QueueSize     int
	BatchSize     int
	PollInterval  time.Duration
	Lease         time.Duration
	HandleTimeout time.Duration
	MaxAttempts   int
}

type Processor struct {
	store    ports.InboxStore
	handler  Handler
	metrics  ports.Metrics
	logger   *slog.Logger
	config   Config
	workerID string
	pool     *workerpool.Pool[ports.InboxMessage]
}

func New(store ports.InboxStore, handler Handler, metrics ports.Metrics, logger *slog.Logger, config Config) *Processor {
	if metrics == nil {
		metrics = ports.NopMetrics{}
	}
	processor := &Processor{
		store: store, handler: handler, metrics: metrics, logger: logger,
		config: config, workerID: uuid.NewString(),
	}
	processor.pool = workerpool.New(config.Workers, config.QueueSize, processor.process)
	return processor
}

func (p *Processor) Run(ctx context.Context) error {
	p.pool.Start(ctx)
	ticker := time.NewTicker(p.config.PollInterval)
	defer ticker.Stop()
	defer p.pool.Close()
	p.logger.Info("inbox processor started", "worker_id", p.workerID, "workers", p.config.Workers)
	for {
		if err := p.poll(ctx); err != nil && ctx.Err() == nil {
			p.logger.Error("claim inbox batch", "error", err)
		}
		select {
		case <-ctx.Done():
			p.logger.Info("inbox processor stopping", "worker_id", p.workerID)
			return nil
		case <-ticker.C:
		}
	}
}

func (p *Processor) poll(ctx context.Context) error {
	messages, err := p.store.ClaimInbox(ctx, p.workerID, p.config.BatchSize, p.config.Lease)
	if err != nil {
		return err
	}
	for _, message := range messages {
		if err := p.pool.Submit(ctx, message); err != nil {
			return err
		}
	}
	return nil
}

func (p *Processor) process(parent context.Context, message ports.InboxMessage) {
	ctx, cancel := context.WithTimeout(parent, p.config.HandleTimeout)
	defer cancel()
	if err := p.handler(ctx, message); err != nil {
		dead := message.Attempts >= p.config.MaxAttempts
		delay := retryDelay(message.Attempts)
		markErr := p.store.MarkInboxFailed(parent, message.ID, p.workerID, truncate(err.Error(), 1000), time.Now().UTC().Add(delay), dead)
		p.metrics.InboxFailed(message.Type)
		p.logger.Error("process inbox event", "event_id", message.ID, "event_type", message.Type, "attempt", message.Attempts, "dead", dead, "error", err, "mark_error", markErr)
		return
	}
	if err := p.store.MarkProcessed(parent, message.ID, p.workerID, time.Now().UTC()); err != nil {
		p.logger.Error("mark inbox event processed", "event_id", message.ID, "error", err)
		return
	}
	p.metrics.InboxProcessed(message.Type)
}

// EnqueueHandler adapts an InboxStore into a RabbitMQ delivery handler: the
// event is persisted before the delivery is acknowledged, and duplicates are
// absorbed by the inbox primary key and acknowledged without reprocessing.
func EnqueueHandler(store ports.InboxStore, metrics ports.Metrics, logger *slog.Logger) func(context.Context, []byte) error {
	if metrics == nil {
		metrics = ports.NopMetrics{}
	}
	return func(ctx context.Context, body []byte) error {
		var event struct {
			ID   string `json:"id"`
			Type string `json:"type"`
		}
		if err := json.Unmarshal(body, &event); err != nil {
			return fmt.Errorf("decode event envelope: %w", err)
		}
		if event.ID == "" || event.Type == "" {
			return fmt.Errorf("event envelope missing id or type")
		}
		accepted, err := store.Enqueue(ctx, event.ID, event.Type, body)
		if err != nil {
			return err
		}
		if !accepted {
			metrics.InboxDuplicate(event.Type)
			logger.Info("duplicate event acknowledged", "event_id", event.ID, "event_type", event.Type)
		}
		return nil
	}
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
