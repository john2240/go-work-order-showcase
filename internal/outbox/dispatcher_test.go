package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type recoveringPublisher struct {
	calls     atomic.Int64
	published chan struct{}
}

func (p *recoveringPublisher) Publish(context.Context, ports.OutboxMessage) error {
	if p.calls.Add(1) == 1 {
		return errors.New("broker unavailable")
	}
	select {
	case p.published <- struct{}{}:
	default:
	}
	return nil
}

func (*recoveringPublisher) Close() error { return nil }

func TestDispatcherRetriesAndEventuallyPublishes(t *testing.T) {
	store := memory.New()
	now := time.Now().UTC()
	order, err := domain.NewWorkOrder(uuid.NewString(), "WO-RETRY", "applicant", "Retry", "", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Create(context.Background(), "create", "hash", order, order.CreatedEvent(uuid.NewString())); err != nil {
		t.Fatal(err)
	}
	publisher := &recoveringPublisher{published: make(chan struct{}, 1)}
	dispatcher := New(store, publisher, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		Workers: 1, QueueSize: 1, BatchSize: 1, PollInterval: 10 * time.Millisecond,
		Lease: 100 * time.Millisecond, PublishTimeout: 100 * time.Millisecond, MaxAttempts: 3,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- dispatcher.Run(ctx) }()

	select {
	case <-publisher.published:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("event was not published after retry")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls := publisher.calls.Load(); calls != 2 {
		t.Fatalf("publish calls=%d want=2", calls)
	}
	claimed, err := store.Claim(context.Background(), "other-worker", 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 0 {
		t.Fatalf("published event was claimable again: %+v", claimed)
	}
}
