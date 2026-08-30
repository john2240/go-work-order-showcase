package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/john2240/go-work-order-showcase/internal/adapters/memory"
	"github.com/john2240/go-work-order-showcase/internal/application"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/observability"
)

func TestCreateAssignAndOptimisticConflict(t *testing.T) {
	store := memory.New()
	registry := prometheus.NewRegistry()
	handler := New(application.NewService(store, observability.NewMetrics(registry), time.Second), slog.New(slog.NewTextHandler(io.Discard, nil)), registry)
	server := httptest.NewServer(handler)
	defer server.Close()

	created := doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders", "create-1", "", map[string]any{
		"applicant_id": "11111111-1111-1111-1111-111111111111", "title": "Customs declaration",
	}, http.StatusCreated)
	var order domain.WorkOrder
	if err := json.Unmarshal(created, &order); err != nil {
		t.Fatal(err)
	}

	assigned := doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders/"+order.ID+"/assign", "assign-1", `"1"`, map[string]any{
		"actor_id": "33333333-3333-3333-3333-333333333333", "provider_id": "22222222-2222-2222-2222-222222222222",
	}, http.StatusOK)
	if err := json.Unmarshal(assigned, &order); err != nil {
		t.Fatal(err)
	}
	if order.Status != domain.StatusAssigned || order.Version != 2 {
		t.Fatalf("unexpected assigned order: %+v", order)
	}

	doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders/"+order.ID+"/assign", "assign-2", `"1"`, map[string]any{
		"actor_id": "44444444-4444-4444-4444-444444444444", "provider_id": "55555555-5555-5555-5555-555555555555",
	}, http.StatusConflict)
}

func TestRejectsInvalidContractInput(t *testing.T) {
	store := memory.New()
	registry := prometheus.NewRegistry()
	handler := New(application.NewService(store, observability.NewMetrics(registry), time.Second), slog.New(slog.NewTextHandler(io.Discard, nil)), registry)
	server := httptest.NewServer(handler)
	defer server.Close()

	doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders", "invalid-applicant", "", map[string]any{
		"applicant_id": "not-a-uuid", "title": "Invalid applicant",
	}, http.StatusBadRequest)
	created := doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders", "valid-order", "", map[string]any{
		"applicant_id": "11111111-1111-1111-1111-111111111111", "title": "Valid order",
	}, http.StatusCreated)
	var order domain.WorkOrder
	if err := json.Unmarshal(created, &order); err != nil {
		t.Fatal(err)
	}
	doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders/"+order.ID+"/assign", "missing-actor", `"1"`, map[string]any{
		"provider_id": "22222222-2222-2222-2222-222222222222",
	}, http.StatusBadRequest)

	response, err := server.Client().Get(server.URL + "/orders/not-a-uuid")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid order ID status=%d want=%d", response.StatusCode, http.StatusBadRequest)
	}
}

func doJSON(t *testing.T, client *http.Client, method, url, key, version string, body any, wantStatus int) []byte {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(method, url, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	if version != "" {
		request.Header.Set("If-Match", version)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != wantStatus {
		t.Fatalf("status=%d want=%d body=%s", response.StatusCode, wantStatus, responseBody)
	}
	return responseBody
}
