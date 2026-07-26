.DEFAULT_GOAL := help

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse HEAD 2>/dev/null || echo none)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildDate=$(BUILD_DATE)

.PHONY: help fmt fmt-check build run test race vet mod-verify integration benchmark perf-create perf-lifecycle perf-online-3000 check clean compose-up compose-down compose-logs

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make <target>\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format Go source
	gofmt -w $$(find cmd internal integration -type f -name '*.go')

fmt-check: ## Verify Go source formatting
	@test -z "$$(gofmt -l $$(find cmd internal integration -type f -name '*.go'))"

build: ## Build the server binary
	mkdir -p bin
	go build -trimpath -ldflags="$(LDFLAGS)" -o bin/work-order ./cmd/server

run: ## Run in the default in-memory mode
	go run ./cmd/server

test: ## Run unit and contract tests
	go test -shuffle=on ./...

race: ## Run unit tests with the race detector
	go test -race -shuffle=on ./...

vet: ## Run go vet
	go vet ./...

mod-verify: ## Verify downloaded modules and go.mod consistency
	go mod verify
	@before="$$(sha256sum go.mod go.sum)"; go mod tidy; after="$$(sha256sum go.mod go.sum)"; test "$$before" = "$$after"

integration: ## Run PostgreSQL and RabbitMQ Testcontainers tests
	go test -tags=integration -count=1 -timeout=10m -v ./integration

benchmark: ## Run application microbenchmarks
	go test -run='^$$' -bench=. -benchmem ./internal/application

perf-create: ## Run the k6 create-order baseline
	./performance/run.sh create

perf-lifecycle: ## Run the k6 complete-lifecycle baseline
	./performance/run.sh lifecycle

perf-online-3000: ## Run the 3000-VU low-frequency online-user scenario
	./performance/run.sh online_3000

check: fmt-check mod-verify vet test race integration ## Run the complete quality gate

clean: ## Remove local build and coverage output
	rm -rf bin dist coverage.out

compose-up: ## Start the complete local stack
	docker compose up --build -d --wait

compose-down: ## Stop the local stack
	docker compose down

compose-logs: ## Follow application logs
	docker compose logs -f app
