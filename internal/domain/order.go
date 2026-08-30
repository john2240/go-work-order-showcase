package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const MaxTitleLength = 200

type Status string

const (
	StatusPending    Status = "pending"
	StatusAssigned   Status = "assigned"
	StatusAccepted   Status = "accepted"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusReviewed   Status = "reviewed"
)

type CommandType string

const (
	CommandAssign   CommandType = "assign"
	CommandAccept   CommandType = "accept"
	CommandStart    CommandType = "start"
	CommandComplete CommandType = "complete"
	CommandReview   CommandType = "review"
)

var (
	ErrInvalidTransition = errors.New("invalid work-order transition")
	ErrInvalidInput      = errors.New("invalid work-order input")
)

type WorkOrder struct {
	ID          string     `json:"id"`
	Number      string     `json:"number"`
	ApplicantID string     `json:"applicant_id"`
	ProviderID  string     `json:"provider_id,omitempty"`
	Title       string     `json:"title"`
	Description string     `json:"description,omitempty"`
	Status      Status     `json:"status"`
	Version     int64      `json:"version"`
	Rating      int        `json:"rating,omitempty"`
	Review      string     `json:"review,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	AssignedAt  *time.Time `json:"assigned_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

type Command struct {
	Type       CommandType
	ActorID    string
	ProviderID string
	Rating     int
	Review     string
	Now        time.Time
}

type Event struct {
	ID               string         `json:"id"`
	AggregateID      string         `json:"aggregate_id"`
	AggregateVersion int64          `json:"aggregate_version"`
	Type             string         `json:"type"`
	OccurredAt       time.Time      `json:"occurred_at"`
	Payload          map[string]any `json:"payload"`
}

func NewWorkOrder(id, number, applicantID, title, description string, now time.Time) (WorkOrder, error) {
	title = strings.TrimSpace(title)
	if strings.TrimSpace(id) == "" || strings.TrimSpace(applicantID) == "" || title == "" {
		return WorkOrder{}, fmt.Errorf("%w: id, applicant_id and title are required", ErrInvalidInput)
	}
	if utf8.RuneCountInString(title) > MaxTitleLength {
		return WorkOrder{}, fmt.Errorf("%w: title must not exceed %d characters", ErrInvalidInput, MaxTitleLength)
	}
	return WorkOrder{
		ID:          id,
		Number:      number,
		ApplicantID: applicantID,
		Title:       title,
		Description: strings.TrimSpace(description),
		Status:      StatusPending,
		Version:     1,
		CreatedAt:   now.UTC(),
		UpdatedAt:   now.UTC(),
	}, nil
}

func (o WorkOrder) Apply(command Command, eventID string) (WorkOrder, Event, error) {
	if command.Now.IsZero() {
		command.Now = time.Now().UTC()
	}
	next := o
	payload := map[string]any{
		"order_id":        o.ID,
		"previous_status": o.Status,
		"actor_id":        command.ActorID,
	}

	switch command.Type {
	case CommandAssign:
		if o.Status != StatusPending || command.ActorID == "" || command.ProviderID == "" {
			return WorkOrder{}, Event{}, transitionError(o.Status, command.Type)
		}
		next.Status = StatusAssigned
		next.ProviderID = command.ProviderID
		assignedAt := command.Now.UTC()
		next.AssignedAt = &assignedAt
		payload["provider_id"] = command.ProviderID
	case CommandAccept:
		if o.Status != StatusAssigned || command.ActorID == "" || command.ActorID != o.ProviderID {
			return WorkOrder{}, Event{}, transitionError(o.Status, command.Type)
		}
		next.Status = StatusAccepted
	case CommandStart:
		if o.Status != StatusAccepted || command.ActorID != o.ProviderID {
			return WorkOrder{}, Event{}, transitionError(o.Status, command.Type)
		}
		next.Status = StatusProcessing
	case CommandComplete:
		if o.Status != StatusProcessing || command.ActorID != o.ProviderID {
			return WorkOrder{}, Event{}, transitionError(o.Status, command.Type)
		}
		next.Status = StatusCompleted
		completedAt := command.Now.UTC()
		next.CompletedAt = &completedAt
	case CommandReview:
		if o.Status != StatusCompleted || command.ActorID != o.ApplicantID || command.Rating < 1 || command.Rating > 5 {
			return WorkOrder{}, Event{}, transitionError(o.Status, command.Type)
		}
		next.Status = StatusReviewed
		next.Rating = command.Rating
		next.Review = strings.TrimSpace(command.Review)
		payload["rating"] = command.Rating
		payload["review"] = next.Review
	default:
		return WorkOrder{}, Event{}, fmt.Errorf("%w: unknown command %q", ErrInvalidInput, command.Type)
	}

	next.Version++
	next.UpdatedAt = command.Now.UTC()
	payload["status"] = next.Status
	payload["version"] = next.Version

	event := Event{
		ID:               eventID,
		AggregateID:      next.ID,
		AggregateVersion: next.Version,
		Type:             "work_order." + string(command.Type) + "ed",
		OccurredAt:       command.Now.UTC(),
		Payload:          payload,
	}
	if command.Type == CommandComplete {
		event.Type = "work_order.completed"
	}
	return next, event, nil
}

func (o WorkOrder) CreatedEvent(eventID string) Event {
	return Event{
		ID:               eventID,
		AggregateID:      o.ID,
		AggregateVersion: o.Version,
		Type:             "work_order.created",
		OccurredAt:       o.CreatedAt,
		Payload: map[string]any{
			"order_id":     o.ID,
			"number":       o.Number,
			"applicant_id": o.ApplicantID,
			"status":       o.Status,
			"version":      o.Version,
		},
	}
}

func transitionError(status Status, command CommandType) error {
	return fmt.Errorf("%w: cannot %s order in %s", ErrInvalidTransition, command, status)
}
