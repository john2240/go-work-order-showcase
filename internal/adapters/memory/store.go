package memory

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type idempotencyRecord struct {
	hash  string
	order domain.WorkOrder
}

type outboxRecord struct {
	message     ports.OutboxMessage
	status      string
	workerID    string
	lockedUntil time.Time
	nextAttempt time.Time
}

type inboxRecord struct {
	message     ports.InboxMessage
	status      string
	workerID    string
	lockedUntil time.Time
	nextAttempt time.Time
}

type Store struct {
	mu         sync.Mutex
	orders     map[string]domain.WorkOrder
	idem       map[string]idempotencyRecord
	outbox     map[string]outboxRecord
	ordered    []string
	inbox      map[string]inboxRecord
	inboxOrder []string
}

func New() *Store {
	return &Store{
		orders: make(map[string]domain.WorkOrder),
		idem:   make(map[string]idempotencyRecord),
		outbox: make(map[string]outboxRecord),
		inbox:  make(map[string]inboxRecord),
	}
}

func (s *Store) Create(_ context.Context, key, requestHash string, order domain.WorkOrder, event domain.Event) (domain.WorkOrder, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if record, ok := s.idem[key]; ok {
		if record.hash != requestHash {
			return domain.WorkOrder{}, false, ports.ErrIdempotencyConflict
		}
		return record.order, true, nil
	}
	if _, exists := s.orders[order.ID]; exists {
		return domain.WorkOrder{}, false, ports.ErrVersionConflict
	}
	s.orders[order.ID] = order
	s.idem[key] = idempotencyRecord{hash: requestHash, order: order}
	s.addEvent(event)
	return order, false, nil
}

func (s *Store) Get(_ context.Context, id string) (domain.WorkOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, ok := s.orders[id]
	if !ok {
		return domain.WorkOrder{}, ports.ErrNotFound
	}
	return order, nil
}

func (s *Store) Transition(_ context.Context, key, requestHash, id string, expectedVersion int64, apply ports.TransitionFunc) (domain.WorkOrder, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if record, ok := s.idem[key]; ok {
		if record.hash != requestHash {
			return domain.WorkOrder{}, false, ports.ErrIdempotencyConflict
		}
		return record.order, true, nil
	}
	current, ok := s.orders[id]
	if !ok {
		return domain.WorkOrder{}, false, ports.ErrNotFound
	}
	if current.Version != expectedVersion {
		return domain.WorkOrder{}, false, ports.ErrVersionConflict
	}
	next, event, err := apply(current)
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	s.orders[id] = next
	s.idem[key] = idempotencyRecord{hash: requestHash, order: next}
	s.addEvent(event)
	return next, false, nil
}

func (s *Store) Ping(context.Context) error { return nil }

func (s *Store) Claim(_ context.Context, workerID string, limit int, lease time.Duration) ([]ports.OutboxMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	messages := make([]ports.OutboxMessage, 0, limit)
	for _, id := range s.ordered {
		record := s.outbox[id]
		claimable := record.status == "pending" || (record.status == "processing" && record.lockedUntil.Before(now))
		if !claimable || record.nextAttempt.After(now) {
			continue
		}
		record.status = "processing"
		record.workerID = workerID
		record.lockedUntil = now.Add(lease)
		record.message.Attempts++
		s.outbox[id] = record
		messages = append(messages, record.message)
		if len(messages) == limit {
			break
		}
	}
	return messages, nil
}

func (s *Store) MarkPublished(_ context.Context, id, workerID string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.outbox[id]
	if !ok || record.workerID != workerID {
		return ports.ErrNotFound
	}
	record.status = "published"
	s.outbox[id] = record
	return nil
}

func (s *Store) MarkFailed(_ context.Context, id, workerID, _ string, nextAttempt time.Time, dead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.outbox[id]
	if !ok || record.workerID != workerID {
		return ports.ErrNotFound
	}
	record.status = "pending"
	if dead {
		record.status = "dead"
	}
	record.nextAttempt = nextAttempt
	record.workerID = ""
	s.outbox[id] = record
	return nil
}

func (s *Store) Enqueue(_ context.Context, id, eventType string, payload []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.inbox[id]; exists {
		return false, nil
	}
	s.inbox[id] = inboxRecord{
		message: ports.InboxMessage{ID: id, Type: eventType, Payload: payload, ReceivedAt: time.Now().UTC()},
		status:  "pending",
	}
	s.inboxOrder = append(s.inboxOrder, id)
	return true, nil
}

func (s *Store) ClaimInbox(_ context.Context, workerID string, limit int, lease time.Duration) ([]ports.InboxMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	messages := make([]ports.InboxMessage, 0, limit)
	for _, id := range s.inboxOrder {
		record := s.inbox[id]
		claimable := record.status == "pending" || (record.status == "processing" && record.lockedUntil.Before(now))
		if !claimable || record.nextAttempt.After(now) {
			continue
		}
		record.status = "processing"
		record.workerID = workerID
		record.lockedUntil = now.Add(lease)
		record.message.Attempts++
		s.inbox[id] = record
		messages = append(messages, record.message)
		if len(messages) == limit {
			break
		}
	}
	return messages, nil
}

func (s *Store) MarkProcessed(_ context.Context, id, workerID string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.inbox[id]
	if !ok || record.workerID != workerID {
		return ports.ErrNotFound
	}
	record.status = "processed"
	s.inbox[id] = record
	return nil
}

func (s *Store) MarkInboxFailed(_ context.Context, id, workerID, _ string, nextAttempt time.Time, dead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.inbox[id]
	if !ok || record.workerID != workerID {
		return ports.ErrNotFound
	}
	record.status = "pending"
	if dead {
		record.status = "dead"
	}
	record.nextAttempt = nextAttempt
	record.workerID = ""
	s.inbox[id] = record
	return nil
}

func (s *Store) addEvent(event domain.Event) {
	payload, _ := json.Marshal(event.Payload)
	message := ports.OutboxMessage{
		ID:               event.ID,
		AggregateID:      event.AggregateID,
		AggregateVersion: event.AggregateVersion,
		Type:             event.Type,
		Payload:          payload,
		OccurredAt:       event.OccurredAt,
	}
	s.outbox[event.ID] = outboxRecord{message: message, status: "pending"}
	s.ordered = append(s.ordered, event.ID)
}
