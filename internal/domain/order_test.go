package domain

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestWorkOrderLifecycle(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	order, err := NewWorkOrder("order-1", "WO-1", "applicant-1", "Export paperwork", "", now)
	if err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		command Command
		status  Status
	}{
		{Command{Type: CommandAssign, ActorID: "admin-1", ProviderID: "provider-1", Now: now.Add(time.Minute)}, StatusAssigned},
		{Command{Type: CommandAccept, ActorID: "provider-1", Now: now.Add(2 * time.Minute)}, StatusAccepted},
		{Command{Type: CommandStart, ActorID: "provider-1", Now: now.Add(3 * time.Minute)}, StatusProcessing},
		{Command{Type: CommandComplete, ActorID: "provider-1", Now: now.Add(4 * time.Minute)}, StatusCompleted},
		{Command{Type: CommandReview, ActorID: "applicant-1", Rating: 5, Review: "done", Now: now.Add(5 * time.Minute)}, StatusReviewed},
	}

	for index, step := range steps {
		var event Event
		order, event, err = order.Apply(step.command, "event")
		if err != nil {
			t.Fatalf("step %d: %v", index, err)
		}
		if order.Status != step.status {
			t.Fatalf("step %d: got status %q, want %q", index, order.Status, step.status)
		}
		if event.AggregateVersion != order.Version {
			t.Fatalf("step %d: event version %d differs from order version %d", index, event.AggregateVersion, order.Version)
		}
	}
	if order.Version != 6 || order.ProviderID != "provider-1" || order.Rating != 5 {
		t.Fatalf("unexpected final order: %+v", order)
	}
}

func TestWorkOrderRejectsInvalidTransitionAndActor(t *testing.T) {
	order, err := NewWorkOrder("order-1", "WO-1", "applicant-1", "Test", "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = order.Apply(Command{Type: CommandComplete, ActorID: "provider-1"}, "event-1")
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("got %v, want invalid transition", err)
	}

	_, _, err = order.Apply(Command{Type: CommandAssign, ProviderID: "provider-1"}, "event-2")
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("assignment without actor: got %v, want invalid transition", err)
	}

	assigned, _, err := order.Apply(Command{Type: CommandAssign, ActorID: "admin-1", ProviderID: "provider-1"}, "event-2")
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = assigned.Apply(Command{Type: CommandAccept, ActorID: "provider-2"}, "event-3")
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("got %v, want invalid transition", err)
	}
}

func TestNewWorkOrderRejectsLongTitle(t *testing.T) {
	_, err := NewWorkOrder("order-1", "WO-1", "applicant-1", strings.Repeat("工", MaxTitleLength+1), "", time.Now())
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("got %v, want invalid input", err)
	}
}
