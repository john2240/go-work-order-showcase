package inbox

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
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

func TestEnqueueHandlerAbsorbsDuplicateDeliveries(t *testing.T) {
	store := memory.New()
	handler := EnqueueHandler(store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	body := []byte(`{"id":"7e8a1f52-46f2-4bde-9c40-96e6f8f8a1aa","type":"work_order.created","payload":{}}`)
	if err := handler(context.Background(), body); err != nil {
		t.Fatal(err)
	}
	if err := handler(context.Background(), body); err != nil {
		t.Fatalf("duplicate delivery should be acknowledged, got %v", err)
	}
	claimed, err := store.ClaimInbox(context.Background(), "worker", 10, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 {
		t.Fatalf("claimed %d messages, want 1", len(claimed))
	}
}

func TestEnqueueHandlerRejectsInvalidEnvelope(t *testing.T) {
	store := memory.New()
	handler := EnqueueHandler(store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, body := range []string{`not json`, `{"type":"missing.id"}`} {
		if err := handler(context.Background(), []byte(body)); err == nil {
			t.Fatalf("expected error for body %q", body)
		}
	}
}

func TestProcessorRetriesAndEventuallyProcesses(t *testing.T) {
	store := memory.New()
	eventID := uuid.NewString()
	accepted, err := store.Enqueue(context.Background(), eventID, "work_order.created", []byte(`{"id":"x"}`))
	if err != nil || !accepted {
		t.Fatalf("enqueue: accepted=%t err=%v", accepted, err)
	}

	var calls atomic.Int64
	processed := make(chan struct{}, 1)
	handler := func(context.Context, ports.InboxMessage) error {
		if calls.Add(1) == 1 {
			return errors.New("downstream unavailable")
		}
		select {
		case processed <- struct{}{}:
		default:
		}
		return nil
	}
	processor := New(store, handler, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		Workers: 1, QueueSize: 1, BatchSize: 1, PollInterval: 10 * time.Millisecond,
		Lease: 100 * time.Millisecond, HandleTimeout: 100 * time.Millisecond, MaxAttempts: 3,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- processor.Run(ctx) }()

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("event was not processed after retry")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls=%d want=2", got)
	}
	claimed, err := store.ClaimInbox(context.Background(), "other-worker", 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 0 {
		t.Fatalf("processed event was claimable again: %+v", claimed)
	}
}
