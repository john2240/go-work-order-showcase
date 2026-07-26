//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	dockerclient "github.com/docker/docker/client"
	"github.com/docker/go-connections/nat"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/john2240/go-work-order-showcase/internal/adapters/postgres"
	"github.com/john2240/go-work-order-showcase/internal/adapters/rabbitmq"
	"github.com/john2240/go-work-order-showcase/internal/application"
	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/inbox"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

var (
	postgresContainer testcontainers.Container
	rabbitContainer   testcontainers.Container
	databaseURL       string
	rabbitURL         string
	databasePool      *pgxpool.Pool
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	logger := log.New(io.Discard, "", 0)

	var err error
	postgresContainer, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:18-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_DB": "workorders", "POSTGRES_USER": "workorder", "POSTGRES_PASSWORD": "workorder",
			},
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(time.Minute),
		},
		Started: true,
		Logger:  logger,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start PostgreSQL testcontainer:", err)
		os.Exit(1)
	}
	rabbitContainer, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "rabbitmq:4.1-alpine",
			ExposedPorts: []string{"5672/tcp"},
			Env: map[string]string{
				"RABBITMQ_DEFAULT_USER": "workorder", "RABBITMQ_DEFAULT_PASS": "workorder",
			},
			WaitingFor: wait.ForLog("Server startup complete").WithStartupTimeout(time.Minute),
		},
		Started: true,
		Logger:  logger,
	})
	if err != nil {
		_ = postgresContainer.Terminate(context.Background())
		fmt.Fprintln(os.Stderr, "start RabbitMQ testcontainer:", err)
		os.Exit(1)
	}

	databaseURL, err = containerURL(ctx, postgresContainer, "5432/tcp", "postgres://workorder:workorder@%s:%s/workorders?sslmode=disable")
	if err == nil {
		rabbitURL, err = containerURL(ctx, rabbitContainer, "5672/tcp", "amqp://workorder:workorder@%s:%s/")
	}
	if err == nil {
		databasePool, err = pgxpool.New(ctx, databaseURL)
	}
	if err == nil {
		var migrationFiles []string
		migrationFiles, err = filepath.Glob(filepath.Join("..", "migrations", "*.sql"))
		for _, file := range migrationFiles {
			if err != nil {
				break
			}
			migration, readErr := os.ReadFile(file)
			if readErr != nil {
				err = readErr
				break
			}
			_, err = databasePool.Exec(ctx, string(migration))
		}
	}
	if err != nil {
		cleanupContainers()
		fmt.Fprintln(os.Stderr, "initialize integration environment:", err)
		os.Exit(1)
	}

	code := m.Run()
	databasePool.Close()
	cleanupContainers()
	os.Exit(code)
}

func TestPostgresTransactionRollsBackBusinessAndIdempotency(t *testing.T) {
	resetDatabase(t)
	ctx := context.Background()
	store := openStore(t)
	defer store.Close()

	first := newOrder(t, "first")
	sharedEventID := uuid.NewString()
	if _, _, err := store.Create(ctx, "create-first", "hash-first", first, first.CreatedEvent(sharedEventID)); err != nil {
		t.Fatal(err)
	}
	second := newOrder(t, "second")
	if _, _, err := store.Create(ctx, "create-second", "hash-second", second, second.CreatedEvent(sharedEventID)); err == nil {
		t.Fatal("expected duplicate outbox event to fail the transaction")
	}

	assertCount(t, "SELECT count(*) FROM work_orders WHERE id=$1", second.ID, 0)
	assertCount(t, "SELECT count(*) FROM idempotency_keys WHERE key='create-second'", nil, 0)
	assertCount(t, "SELECT count(*) FROM work_orders WHERE id=$1", first.ID, 1)
	assertCount(t, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", first.ID, 1)
}

func TestPostgresConcurrentAssignmentHasOneWinner(t *testing.T) {
	resetDatabase(t)
	store := openStore(t)
	defer store.Close()
	service := application.NewService(store, nil, 3*time.Second)
	order, _, err := service.Create(context.Background(), "create-order", application.CreateRequest{
		ApplicantID: "11111111-1111-1111-1111-111111111111", Title: "Concurrent assignment",
	})
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	for index, providerID := range []string{
		"22222222-2222-2222-2222-222222222222",
		"33333333-3333-3333-3333-333333333333",
	} {
		go func(index int, providerID string) {
			<-start
			_, _, transitionErr := service.Transition(context.Background(), fmt.Sprintf("assign-%d", index), order.ID, application.TransitionRequest{
				ActorID: "44444444-4444-4444-4444-444444444444", ProviderID: providerID,
				ExpectedVersion: 1, Command: domain.CommandAssign,
			})
			results <- transitionErr
		}(index, providerID)
	}
	close(start)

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
	assertCount(t, "SELECT count(*) FROM work_orders WHERE id=$1 AND status='assigned' AND version=2", order.ID, 1)
	assertCount(t, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", order.ID, 2)
}

func TestPostgresSkipLockedAndExpiredLeaseRecovery(t *testing.T) {
	resetDatabase(t)
	ctx := context.Background()
	store := openStore(t)
	defer store.Close()
	for index := 0; index < 10; index++ {
		order := newOrder(t, fmt.Sprintf("claim-%d", index))
		if _, _, err := store.Create(ctx, fmt.Sprintf("key-%d", index), fmt.Sprintf("hash-%d", index), order, order.CreatedEvent(uuid.NewString())); err != nil {
			t.Fatal(err)
		}
	}

	start := make(chan struct{})
	results := make(chan []ports.OutboxMessage, 2)
	errorsCh := make(chan error, 2)
	for _, worker := range []string{uuid.NewString(), uuid.NewString()} {
		go func(worker string) {
			<-start
			messages, claimErr := store.Claim(ctx, worker, 5, time.Second)
			results <- messages
			errorsCh <- claimErr
		}(worker)
	}
	close(start)
	seen := make(map[string]struct{}, 10)
	for range 2 {
		messages := <-results
		if err := <-errorsCh; err != nil {
			t.Fatal(err)
		}
		for _, message := range messages {
			if _, duplicate := seen[message.ID]; duplicate {
				t.Fatalf("event %s claimed by two workers", message.ID)
			}
			seen[message.ID] = struct{}{}
		}
	}
	if len(seen) != 10 {
		t.Fatalf("claimed %d distinct events, want 10", len(seen))
	}

	resetDatabase(t)
	order := newOrder(t, "lease")
	if _, _, err := store.Create(ctx, "lease-key", "lease-hash", order, order.CreatedEvent(uuid.NewString())); err != nil {
		t.Fatal(err)
	}
	first, err := store.Claim(ctx, uuid.NewString(), 1, 150*time.Millisecond)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim: messages=%d err=%v", len(first), err)
	}
	if immediate, err := store.Claim(ctx, uuid.NewString(), 1, time.Second); err != nil || len(immediate) != 0 {
		t.Fatalf("active lease was stolen: messages=%d err=%v", len(immediate), err)
	}
	time.Sleep(200 * time.Millisecond)
	recovered, err := store.Claim(ctx, uuid.NewString(), 1, time.Second)
	if err != nil || len(recovered) != 1 || recovered[0].ID != first[0].ID || recovered[0].Attempts != 2 {
		t.Fatalf("lease recovery failed: messages=%+v err=%v", recovered, err)
	}
}

func TestRabbitMQDeadLetterAndPublisherReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	exchange := "integration." + uuid.NewString()
	queue := "integration." + uuid.NewString()

	consumer, err := rabbitmq.NewConsumer(rabbitmq.ConsumerConfig{
		URL: rabbitURL, Exchange: exchange, Queue: queue, ConsumerTag: "integration-consumer",
		Workers: 1, QueueSize: 2, HandlerTimeout: 100 * time.Millisecond, MaxRetries: 2,
	}, func(context.Context, []byte) error { return errors.New("forced handler failure") }, logger)
	if err != nil {
		t.Fatal(err)
	}
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.Run(consumerCtx) }()

	publisher, err := rabbitmq.NewPublisher(rabbitURL, exchange)
	if err != nil {
		t.Fatal(err)
	}
	message := testMessage("work_order.created")
	if err := publisher.Publish(ctx, message); err != nil {
		t.Fatal(err)
	}
	waitForQueueCount(t, ctx, queue+".dead", 1)
	stopConsumer()
	select {
	case err := <-consumerDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not stop")
	}
	if err := consumer.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Fatal(err)
	}

	dockerClient, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	defer dockerClient.Close()
	if err := dockerClient.ContainerPause(ctx, rabbitContainer.GetContainerID()); err != nil {
		t.Fatal(err)
	}
	publishCtx, publishCancel := context.WithTimeout(ctx, 2*time.Second)
	err = publisher.Publish(publishCtx, testMessage("work_order.assigned"))
	publishCancel()
	if err == nil {
		t.Fatal("publish unexpectedly succeeded while RabbitMQ was paused")
	}
	if err := dockerClient.ContainerUnpause(ctx, rabbitContainer.GetContainerID()); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 2*time.Second)
		err = publisher.Publish(attemptCtx, testMessage("work_order.completed"))
		attemptCancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("publisher did not reconnect: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestInboxProcessesRedeliveredEventExactlyOnce(t *testing.T) {
	resetDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := openStore(t)
	defer store.Close()
	exchange := "integration." + uuid.NewString()
	queue := "integration." + uuid.NewString()

	consumer, err := rabbitmq.NewConsumer(rabbitmq.ConsumerConfig{
		URL: rabbitURL, Exchange: exchange, Queue: queue, ConsumerTag: "inbox-consumer",
		Workers: 2, QueueSize: 4, HandlerTimeout: time.Second, MaxRetries: 2,
	}, inbox.EnqueueHandler(store, nil, logger), logger)
	if err != nil {
		t.Fatal(err)
	}
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.Run(consumerCtx) }()

	var handled atomic.Int64
	processor := inbox.New(store, func(context.Context, ports.InboxMessage) error {
		handled.Add(1)
		return nil
	}, nil, logger, inbox.Config{
		Workers: 2, QueueSize: 4, BatchSize: 10, PollInterval: 50 * time.Millisecond,
		Lease: 5 * time.Second, HandleTimeout: time.Second, MaxAttempts: 3,
	})
	processorCtx, stopProcessor := context.WithCancel(ctx)
	defer stopProcessor()
	processorDone := make(chan error, 1)
	go func() { processorDone <- processor.Run(processorCtx) }()

	publisher, err := rabbitmq.NewPublisher(rabbitURL, exchange)
	if err != nil {
		t.Fatal(err)
	}
	message := testMessage("work_order.created")
	for range 2 {
		if err := publisher.Publish(ctx, message); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(15 * time.Second)
	for {
		var processedCount int
		if err := databasePool.QueryRow(context.Background(),
			"SELECT count(*) FROM inbox_events WHERE id=$1 AND status='processed'", message.ID).Scan(&processedCount); err != nil {
			t.Fatal(err)
		}
		if processedCount == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("event was not processed")
		}
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	assertCount(t, "SELECT count(*) FROM inbox_events WHERE id=$1", message.ID, 1)
	if got := handled.Load(); got != 1 {
		t.Fatalf("handler invocations=%d want=1", got)
	}

	stopConsumer()
	stopProcessor()
	for _, done := range []chan error{consumerDone, processorDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("component did not stop")
		}
	}
	if err := consumer.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
}

func containerURL(ctx context.Context, container testcontainers.Container, port nat.Port, format string) (string, error) {
	host, err := container.Host(ctx)
	if err != nil {
		return "", err
	}
	if host == "localhost" {
		host = "127.0.0.1"
	}
	mapped, err := container.MappedPort(ctx, port)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(format, host, mapped.Port()), nil
}

func cleanupContainers() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if rabbitContainer != nil {
		_ = rabbitContainer.Terminate(ctx)
	}
	if postgresContainer != nil {
		_ = postgresContainer.Terminate(ctx)
	}
}

func resetDatabase(t *testing.T) {
	t.Helper()
	if _, err := databasePool.Exec(context.Background(), "TRUNCATE outbox_events, inbox_events, idempotency_keys, work_orders"); err != nil {
		t.Fatal(err)
	}
}

func openStore(t *testing.T) *postgres.Store {
	t.Helper()
	store, err := postgres.New(context.Background(), databaseURL, 10)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func newOrder(t *testing.T, title string) domain.WorkOrder {
	t.Helper()
	order, err := domain.NewWorkOrder(uuid.NewString(), "WO-"+uuid.NewString(), uuid.NewString(), title, "", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	return order
}

func assertCount(t *testing.T, query string, argument any, want int) {
	t.Helper()
	var count int
	var err error
	if argument == nil {
		err = databasePool.QueryRow(context.Background(), query).Scan(&count)
	} else {
		err = databasePool.QueryRow(context.Background(), query, argument).Scan(&count)
	}
	if err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("count=%d want=%d for %s", count, want, query)
	}
}

func testMessage(eventType string) ports.OutboxMessage {
	return ports.OutboxMessage{
		ID: uuid.NewString(), AggregateID: uuid.NewString(), AggregateVersion: 1,
		Type: eventType, Payload: []byte(`{"status":"test"}`), OccurredAt: time.Now().UTC(),
	}
}

func waitForQueueCount(t *testing.T, ctx context.Context, queue string, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		connection, err := amqp.Dial(rabbitURL)
		if err == nil {
			channel, channelErr := connection.Channel()
			if channelErr == nil {
				state, inspectErr := channel.QueueInspect(queue)
				_ = channel.Close()
				_ = connection.Close()
				if inspectErr == nil && state.Messages >= want {
					return
				}
			} else {
				_ = connection.Close()
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %s did not reach %d messages", queue, want)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
