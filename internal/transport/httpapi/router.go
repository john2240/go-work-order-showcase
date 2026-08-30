package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"

	"github.com/john2240/go-work-order-showcase/internal/application"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Handler struct {
	service *application.Service
	logger  *slog.Logger
}

func New(service *application.Service, logger *slog.Logger, registry *prometheus.Registry) http.Handler {
	handler := &Handler{service: service, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.health)
	mux.HandleFunc("GET /readyz", handler.ready)
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /orders", handler.create)
	mux.HandleFunc("GET /orders/{id}", handler.get)
	mux.HandleFunc("POST /orders/{id}/assign", handler.transition(domain.CommandAssign))
	mux.HandleFunc("POST /orders/{id}/accept", handler.transition(domain.CommandAccept))
	mux.HandleFunc("POST /orders/{id}/start", handler.transition(domain.CommandStart))
	mux.HandleFunc("POST /orders/{id}/complete", handler.transition(domain.CommandComplete))
	mux.HandleFunc("POST /orders/{id}/review", handler.transition(domain.CommandReview))
	return handler.recover(handler.requestID(handler.accessLog(handler.trace(mux))))
}

func (h *Handler) health(response http.ResponseWriter, _ *http.Request) {
	writeJSON(response, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) ready(response http.ResponseWriter, request *http.Request) {
	if err := h.service.Ping(request.Context()); err != nil {
		writeError(response, err)
		return
	}
	writeJSON(response, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handler) create(response http.ResponseWriter, request *http.Request) {
	var input application.CreateRequest
	if err := decodeJSON(response, request, &input); err != nil {
		writeError(response, err)
		return
	}
	order, replay, err := h.service.Create(request.Context(), request.Header.Get("Idempotency-Key"), input)
	if err != nil {
		writeError(response, err)
		return
	}
	writeOrder(response, order, replay, http.StatusCreated)
}

func (h *Handler) get(response http.ResponseWriter, request *http.Request) {
	order, err := h.service.Get(request.Context(), request.PathValue("id"))
	if err != nil {
		writeError(response, err)
		return
	}
	writeOrder(response, order, false, http.StatusOK)
}

func (h *Handler) transition(command domain.CommandType) http.HandlerFunc {
	return func(response http.ResponseWriter, request *http.Request) {
		var actorID, providerID, review string
		var rating int
		switch command {
		case domain.CommandAssign:
			var input struct {
				ActorID    string `json:"actor_id"`
				ProviderID string `json:"provider_id"`
			}
			if err := decodeJSON(response, request, &input); err != nil {
				writeError(response, err)
				return
			}
			actorID, providerID = input.ActorID, input.ProviderID
		case domain.CommandReview:
			var input struct {
				ActorID string `json:"actor_id"`
				Rating  int    `json:"rating"`
				Review  string `json:"review"`
			}
			if err := decodeJSON(response, request, &input); err != nil {
				writeError(response, err)
				return
			}
			actorID, rating, review = input.ActorID, input.Rating, input.Review
		default:
			var input struct {
				ActorID string `json:"actor_id"`
			}
			if err := decodeJSON(response, request, &input); err != nil {
				writeError(response, err)
				return
			}
			actorID = input.ActorID
		}
		version, err := parseVersion(request.Header.Get("If-Match"))
		if err != nil {
			writeError(response, err)
			return
		}
		order, replay, err := h.service.Transition(request.Context(), request.Header.Get("Idempotency-Key"), request.PathValue("id"), application.TransitionRequest{
			ActorID: actorID, ProviderID: providerID, ExpectedVersion: version,
			Command: command, Rating: rating, Review: review,
		})
		if err != nil {
			writeError(response, err)
			return
		}
		writeOrder(response, order, replay, http.StatusOK)
	}
}

func (h *Handler) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		requestID := request.Header.Get("X-Request-ID")
		if requestID == "" || len(requestID) > 64 {
			requestID = uuid.NewString()
		}
		response.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(response, request.WithContext(context.WithValue(request.Context(), requestIDKey{}, requestID)))
	})
}

func (h *Handler) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: response, status: http.StatusOK}
		next.ServeHTTP(recorder, request)
		h.logger.Info("http request", "method", request.Method, "path", request.URL.Path, "status", recorder.status, "elapsed_ms", time.Since(started).Milliseconds(), "request_id", request.Context().Value(requestIDKey{}))
	})
}

func (h *Handler) trace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		propagator := otel.GetTextMapPropagator()
		ctx := propagator.Extract(request.Context(), propagation.HeaderCarrier(request.Header))
		ctx, span := otel.Tracer("work-order/http").Start(ctx, request.Method+" "+request.URL.Path)
		span.SetAttributes(attribute.String("http.request.method", request.Method), attribute.String("url.path", request.URL.Path))
		defer span.End()
		next.ServeHTTP(response, request.WithContext(ctx))
	})
}

func (h *Handler) recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				h.logger.Error("panic recovered", "panic", recovered, "stack", string(debug.Stack()))
				writeJSON(response, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
			}
		}()
		next.ServeHTTP(response, request)
	})
}

type requestIDKey struct{}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

type errorResponse struct {
	Error string `json:"error"`
}

func decodeJSON(response http.ResponseWriter, request *http.Request, target any) error {
	request.Body = http.MaxBytesReader(response, request.Body, 1<<20)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("%w: malformed JSON: %v", domain.ErrInvalidInput, err)
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return fmt.Errorf("%w: request body must contain one JSON object", domain.ErrInvalidInput)
	}
	return nil
}

func parseVersion(value string) (int64, error) {
	value = strings.Trim(value, "\" ")
	version, err := strconv.ParseInt(value, 10, 64)
	if err != nil || version < 1 {
		return 0, fmt.Errorf("%w: If-Match must contain the expected numeric version", domain.ErrInvalidInput)
	}
	return version, nil
}

func writeOrder(response http.ResponseWriter, order domain.WorkOrder, replay bool, status int) {
	response.Header().Set("ETag", fmt.Sprintf("\"%d\"", order.Version))
	if replay {
		response.Header().Set("Idempotent-Replay", "true")
		status = http.StatusOK
	}
	writeJSON(response, status, order)
}

func writeError(response http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	message := "internal server error"
	switch {
	case errors.Is(err, domain.ErrInvalidInput), errors.Is(err, domain.ErrInvalidTransition):
		status, message = http.StatusBadRequest, err.Error()
	case errors.Is(err, ports.ErrNotFound):
		status, message = http.StatusNotFound, err.Error()
	case errors.Is(err, ports.ErrVersionConflict), errors.Is(err, ports.ErrIdempotencyConflict):
		status, message = http.StatusConflict, err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		status, message = http.StatusGatewayTimeout, "operation timed out"
	}
	writeJSON(response, status, errorResponse{Error: message})
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(value)
}
