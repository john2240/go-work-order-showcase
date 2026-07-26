package application

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

func TestIdempotentCreate(t *testing.T) {
	service := NewService(memory.New(), nil, time.Second)
	request := CreateRequest{ApplicantID: "applicant-1", Title: "Test order"}
	first, replay, err := service.Create(context.Background(), "create-key", request)
	if err != nil || replay {
		t.Fatalf("first create: replay=%v err=%v", replay, err)
	}
	second, replay, err := service.Create(context.Background(), "create-key", request)
	if err != nil || !replay || second.ID != first.ID {
		t.Fatalf("replayed create: order=%+v replay=%v err=%v", second, replay, err)
	}
	_, _, err = service.Create(context.Background(), "create-key", CreateRequest{ApplicantID: "applicant-1", Title: "Different"})
	if !errors.Is(err, ports.ErrIdempotencyConflict) {
		t.Fatalf("got %v, want idempotency conflict", err)
	}
}

func TestConcurrentAssignmentAllowsOneWinner(t *testing.T) {
	service := NewService(memory.New(), nil, time.Second)
	order, _, err := service.Create(context.Background(), "create-key", CreateRequest{ApplicantID: "applicant-1", Title: "Test order"})
	if err != nil {
		t.Fatal(err)
	}

	results := make(chan error, 2)
	var start sync.WaitGroup
	start.Add(1)
	for _, provider := range []string{"provider-1", "provider-2"} {
		go func(provider string) {
			start.Wait()
			_, _, err := service.Transition(context.Background(), "assign-key-"+provider, order.ID, TransitionRequest{
				ActorID: "admin", ProviderID: provider, ExpectedVersion: order.Version, Command: domain.CommandAssign,
			})
			results <- err
		}(provider)
	}
	start.Done()

	var successes, conflicts int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			successes++
		case errors.Is(err, ports.ErrVersionConflict):
			conflicts++
		default:
			t.Fatalf("unexpected assignment error: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("successes=%d conflicts=%d, want one each", successes, conflicts)
	}
}
