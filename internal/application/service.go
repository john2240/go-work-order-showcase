package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Clock func() time.Time
type IDGenerator func() string

type Service struct {
	store   ports.OrderStore
	metrics ports.Metrics
	now     Clock
	newID   IDGenerator
	timeout time.Duration
}

type CreateRequest struct {
	ApplicantID string `json:"applicant_id"`
	Title       string `json:"title"`
	Description string `json:"description"`
}

type TransitionRequest struct {
	ActorID         string             `json:"actor_id"`
	ProviderID      string             `json:"provider_id,omitempty"`
	ExpectedVersion int64              `json:"expected_version"`
	Command         domain.CommandType `json:"command"`
	Rating          int                `json:"rating,omitempty"`
	Review          string             `json:"review,omitempty"`
}

func NewService(store ports.OrderStore, metrics ports.Metrics, timeout time.Duration) *Service {
	if metrics == nil {
		metrics = ports.NopMetrics{}
	}
	return &Service{
		store:   store,
		metrics: metrics,
		now:     func() time.Time { return time.Now().UTC() },
		newID:   uuid.NewString,
		timeout: timeout,
	}
}

func (s *Service) Create(ctx context.Context, key string, request CreateRequest) (order domain.WorkOrder, replay bool, err error) {
	started := time.Now()
	ctx, span := otel.Tracer("work-order/application").Start(ctx, "work_order.create")
	defer span.End()
	defer func() { s.record("create", replay, err, started) }()

	if key == "" {
		return domain.WorkOrder{}, false, fmt.Errorf("%w: Idempotency-Key is required", domain.ErrInvalidInput)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	now := s.now()
	id := s.newID()
	number := fmt.Sprintf("WO-%s-%s", now.Format("20060102"), id[:8])
	order, err = domain.NewWorkOrder(id, number, request.ApplicantID, request.Title, request.Description, now)
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	span.SetAttributes(attribute.String("work_order.id", order.ID))
	return s.store.Create(ctx, key, hashRequest(request), order, order.CreatedEvent(s.newID()))
}

func (s *Service) Get(ctx context.Context, id string) (domain.WorkOrder, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.Get(ctx, id)
}

func (s *Service) Transition(ctx context.Context, key, id string, request TransitionRequest) (order domain.WorkOrder, replay bool, err error) {
	started := time.Now()
	commandName := string(request.Command)
	ctx, span := otel.Tracer("work-order/application").Start(ctx, "work_order."+commandName)
	defer span.End()
	defer func() { s.record(commandName, replay, err, started) }()

	if key == "" || id == "" || request.ExpectedVersion < 1 {
		return domain.WorkOrder{}, false, fmt.Errorf("%w: idempotency key, id and expected_version are required", domain.ErrInvalidInput)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	span.SetAttributes(attribute.String("work_order.id", id), attribute.Int64("work_order.expected_version", request.ExpectedVersion))

	return s.store.Transition(ctx, key, hashRequest(request), id, request.ExpectedVersion, func(current domain.WorkOrder) (domain.WorkOrder, domain.Event, error) {
		return current.Apply(domain.Command{
			Type:       request.Command,
			ActorID:    request.ActorID,
			ProviderID: request.ProviderID,
			Rating:     request.Rating,
			Review:     request.Review,
			Now:        s.now(),
		}, s.newID())
	})
}

func (s *Service) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.Ping(ctx)
}

func (s *Service) record(command string, replay bool, err error, started time.Time) {
	result := "success"
	if replay {
		result = "replay"
		s.metrics.IdempotencyReplay(command)
	}
	if err != nil {
		result = "error"
		if errors.Is(err, ports.ErrVersionConflict) {
			result = "version_conflict"
		}
	}
	s.metrics.ObserveCommand(command, result, time.Since(started))
}

func hashRequest(value any) string {
	payload, _ := json.Marshal(value)
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
