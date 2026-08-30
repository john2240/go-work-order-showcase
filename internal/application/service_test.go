package application

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

const (
	testApplicantID = "11111111-1111-1111-1111-111111111111"
	testAdminID     = "33333333-3333-3333-3333-333333333333"
	testProviderID1 = "22222222-2222-2222-2222-222222222222"
	testProviderID2 = "44444444-4444-4444-4444-444444444444"
)

func TestIdempotentCreate(t *testing.T) {
	service := NewService(memory.New(), nil, time.Second)
	request := CreateRequest{ApplicantID: testApplicantID, Title: "Test order"}
	first, replay, err := service.Create(context.Background(), "create-key", request)
	if err != nil || replay {
		t.Fatalf("first create: replay=%v err=%v", replay, err)
	}
	second, replay, err := service.Create(context.Background(), "create-key", request)
	if err != nil || !replay || second.ID != first.ID {
		t.Fatalf("replayed create: order=%+v replay=%v err=%v", second, replay, err)
	}
	_, _, err = service.Create(context.Background(), "create-key", CreateRequest{ApplicantID: testApplicantID, Title: "Different"})
	if !errors.Is(err, ports.ErrIdempotencyConflict) {
		t.Fatalf("got %v, want idempotency conflict", err)
	}
}

func TestConcurrentAssignmentAllowsOneWinner(t *testing.T) {
	service := NewService(memory.New(), nil, time.Second)
	order, _, err := service.Create(context.Background(), "create-key", CreateRequest{ApplicantID: testApplicantID, Title: "Test order"})
	if err != nil {
		t.Fatal(err)
	}

	results := make(chan error, 2)
	var start sync.WaitGroup
	start.Add(1)
	for _, provider := range []string{testProviderID1, testProviderID2} {
		go func(provider string) {
			start.Wait()
			_, _, err := service.Transition(context.Background(), "assign-key-"+provider, order.ID, TransitionRequest{
				ActorID: testAdminID, ProviderID: provider, ExpectedVersion: order.Version, Command: domain.CommandAssign,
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

func TestServiceRejectsInvalidContractInput(t *testing.T) {
	service := NewService(memory.New(), nil, time.Second)
	createTests := []struct {
		name    string
		key     string
		request CreateRequest
	}{
		{name: "blank idempotency key", key: " ", request: CreateRequest{ApplicantID: testApplicantID, Title: "Test"}},
		{name: "long idempotency key", key: strings.Repeat("k", MaxIdempotencyKeyLength+1), request: CreateRequest{ApplicantID: testApplicantID, Title: "Test"}},
		{name: "invalid applicant UUID", key: "invalid-applicant", request: CreateRequest{ApplicantID: "applicant-1", Title: "Test"}},
		{name: "long title", key: "long-title", request: CreateRequest{ApplicantID: testApplicantID, Title: strings.Repeat("工", domain.MaxTitleLength+1)}},
	}
	for _, test := range createTests {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := service.Create(context.Background(), test.key, test.request)
			if !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("got %v, want invalid input", err)
			}
		})
	}

	if _, err := service.Get(context.Background(), "not-a-uuid"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("get invalid ID: got %v, want invalid input", err)
	}

	order, _, err := service.Create(context.Background(), "valid-order", CreateRequest{ApplicantID: testApplicantID, Title: "Test"})
	if err != nil {
		t.Fatal(err)
	}
	transitionTests := []struct {
		name    string
		request TransitionRequest
	}{
		{name: "missing actor", request: TransitionRequest{ProviderID: testProviderID1, ExpectedVersion: 1, Command: domain.CommandAssign}},
		{name: "invalid actor UUID", request: TransitionRequest{ActorID: "admin", ProviderID: testProviderID1, ExpectedVersion: 1, Command: domain.CommandAssign}},
		{name: "missing provider", request: TransitionRequest{ActorID: testAdminID, ExpectedVersion: 1, Command: domain.CommandAssign}},
		{name: "unexpected provider", request: TransitionRequest{ActorID: testProviderID1, ProviderID: testProviderID2, ExpectedVersion: 1, Command: domain.CommandAccept}},
	}
	for _, test := range transitionTests {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := service.Transition(context.Background(), "transition-"+test.name, order.ID, test.request)
			if !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("got %v, want invalid input", err)
			}
		})
	}
}
