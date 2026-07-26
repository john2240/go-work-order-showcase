package ports

import (
	"context"
	"errors"
	"time"

	"github.com/john2240/go-work-order-showcase/internal/domain"
)

var (
	ErrNotFound            = errors.New("work order not found")
	ErrVersionConflict     = errors.New("work order version conflict")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request")
)

type TransitionFunc func(domain.WorkOrder) (domain.WorkOrder, domain.Event, error)

type OrderStore interface {
	Create(ctx context.Context, key, requestHash string, order domain.WorkOrder, event domain.Event) (saved domain.WorkOrder, replay bool, err error)
	Get(ctx context.Context, id string) (domain.WorkOrder, error)
	Transition(ctx context.Context, key, requestHash, id string, expectedVersion int64, apply TransitionFunc) (saved domain.WorkOrder, replay bool, err error)
	Ping(ctx context.Context) error
}

type OutboxMessage struct {
	ID               string
	AggregateID      string
	AggregateVersion int64
	Type             string
	Payload          []byte
	Attempts         int
	OccurredAt       time.Time
}

type OutboxStore interface {
	Claim(ctx context.Context, workerID string, limit int, lease time.Duration) ([]OutboxMessage, error)
	MarkPublished(ctx context.Context, id, workerID string, publishedAt time.Time) error
	MarkFailed(ctx context.Context, id, workerID, reason string, nextAttempt time.Time, dead bool) error
}

type EventPublisher interface {
	Publish(ctx context.Context, message OutboxMessage) error
	Close() error
}

type InboxMessage struct {
	ID         string
	Type       string
	Payload    []byte
	Attempts   int
	ReceivedAt time.Time
}

type InboxStore interface {
	Enqueue(ctx context.Context, id, eventType string, payload []byte) (accepted bool, err error)
	ClaimInbox(ctx context.Context, workerID string, limit int, lease time.Duration) ([]InboxMessage, error)
	MarkProcessed(ctx context.Context, id, workerID string, processedAt time.Time) error
	MarkInboxFailed(ctx context.Context, id, workerID, reason string, nextAttempt time.Time, dead bool) error
}

type Metrics interface {
	ObserveCommand(name, result string, elapsed time.Duration)
	IdempotencyReplay(command string)
	OutboxPublished(eventType string)
	OutboxFailed(eventType string)
	InboxDuplicate(eventType string)
	InboxProcessed(eventType string)
	InboxFailed(eventType string)
	SetWorkers(active int)
}

type NopMetrics struct{}

func (NopMetrics) ObserveCommand(string, string, time.Duration) {}
func (NopMetrics) IdempotencyReplay(string)                     {}
func (NopMetrics) OutboxPublished(string)                       {}
func (NopMetrics) OutboxFailed(string)                          {}
func (NopMetrics) InboxDuplicate(string)                        {}
func (NopMetrics) InboxProcessed(string)                        {}
func (NopMetrics) InboxFailed(string)                           {}
func (NopMetrics) SetWorkers(int)                               {}
