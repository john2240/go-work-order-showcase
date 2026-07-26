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
		"applicant_id": "applicant-1", "title": "Customs declaration",
	}, http.StatusCreated)
	var order domain.WorkOrder
	if err := json.Unmarshal(created, &order); err != nil {
		t.Fatal(err)
	}

	assigned := doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders/"+order.ID+"/assign", "assign-1", `"1"`, map[string]any{
		"actor_id": "admin-1", "provider_id": "provider-1",
	}, http.StatusOK)
	if err := json.Unmarshal(assigned, &order); err != nil {
		t.Fatal(err)
	}
	if order.Status != domain.StatusAssigned || order.Version != 2 {
		t.Fatalf("unexpected assigned order: %+v", order)
	}

	doJSON(t, server.Client(), http.MethodPost, server.URL+"/orders/"+order.ID+"/assign", "assign-2", `"1"`, map[string]any{
		"actor_id": "admin-2", "provider_id": "provider-2",
	}, http.StatusConflict)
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
