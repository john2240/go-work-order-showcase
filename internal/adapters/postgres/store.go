package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/john2240/go-work-order-showcase/internal/domain"
	"github.com/john2240/go-work-order-showcase/internal/ports"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, databaseURL string, maxConnections int32) (*Store, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database config: %w", err)
	}
	config.MaxConns = maxConnections
	config.MinConns = min(maxConnections, 4)
	config.MaxConnIdleTime = 5 * time.Minute
	config.MaxConnLifetime = 30 * time.Minute
	config.HealthCheckPeriod = 30 * time.Second
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, "SET application_name = 'go-work-order-showcase'"); err != nil {
			return err
		}
		_, err := conn.Exec(ctx, "SET statement_timeout = '5s'")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create database pool: %w", err)
	}
	store := &Store{pool: pool}
	if err := store.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	return nil
}

func (s *Store) Create(ctx context.Context, key, requestHash string, order domain.WorkOrder, event domain.Event) (saved domain.WorkOrder, replay bool, err error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if replayed, found, err := beginIdempotency(ctx, tx, key, requestHash); err != nil {
		return domain.WorkOrder{}, false, err
	} else if found {
		return replayed, true, nil
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO work_orders (
			id, order_number, applicant_id, provider_id, title, description, status,
			version, rating, review, created_at, updated_at, assigned_at, completed_at
		) VALUES ($1,$2,$3,NULL,$4,$5,$6,$7,NULL,NULL,$8,$8,NULL,NULL)`,
		order.ID, order.Number, order.ApplicantID, order.Title, order.Description,
		order.Status, order.Version, order.CreatedAt,
	)
	if err != nil {
		return domain.WorkOrder{}, false, mapPostgresError(err)
	}
	if err := insertOutbox(ctx, tx, event); err != nil {
		return domain.WorkOrder{}, false, err
	}
	if err := completeIdempotency(ctx, tx, key, order); err != nil {
		return domain.WorkOrder{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.WorkOrder{}, false, err
	}
	return order, false, nil
}

func (s *Store) Get(ctx context.Context, id string) (domain.WorkOrder, error) {
	return scanOrder(s.pool.QueryRow(ctx, selectOrderSQL+" WHERE id=$1", id))
}

func (s *Store) Transition(ctx context.Context, key, requestHash, id string, expectedVersion int64, apply ports.TransitionFunc) (saved domain.WorkOrder, replay bool, err error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if replayed, found, err := beginIdempotency(ctx, tx, key, requestHash); err != nil {
		return domain.WorkOrder{}, false, err
	} else if found {
		return replayed, true, nil
	}

	current, err := scanOrder(tx.QueryRow(ctx, selectOrderSQL+" WHERE id=$1", id))
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	if current.Version != expectedVersion {
		return domain.WorkOrder{}, false, ports.ErrVersionConflict
	}
	next, event, err := apply(current)
	if err != nil {
		return domain.WorkOrder{}, false, err
	}

	tag, err := tx.Exec(ctx, `
		UPDATE work_orders SET
			provider_id=$1, status=$2, version=$3, rating=$4, review=$5,
			updated_at=$6, assigned_at=$7, completed_at=$8
		WHERE id=$9 AND version=$10`,
		nullIfEmpty(next.ProviderID), next.Status, next.Version, nullIfZero(next.Rating),
		nullIfEmpty(next.Review), next.UpdatedAt, next.AssignedAt, next.CompletedAt,
		next.ID, expectedVersion,
	)
	if err != nil {
		return domain.WorkOrder{}, false, mapPostgresError(err)
	}
	if tag.RowsAffected() != 1 {
		return domain.WorkOrder{}, false, ports.ErrVersionConflict
	}
	if err := insertOutbox(ctx, tx, event); err != nil {
		return domain.WorkOrder{}, false, err
	}
	if err := completeIdempotency(ctx, tx, key, next); err != nil {
		return domain.WorkOrder{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.WorkOrder{}, false, err
	}
	return next, false, nil
}

func (s *Store) Claim(ctx context.Context, workerID string, limit int, lease time.Duration) ([]ports.OutboxMessage, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT id FROM outbox_events
			WHERE next_attempt_at <= now()
			  AND (status='pending' OR (status='processing' AND locked_until < now()))
			ORDER BY occurred_at
			FOR UPDATE SKIP LOCKED
			LIMIT $1
		)
		UPDATE outbox_events AS event SET
			status='processing', worker_id=$2, locked_until=now()+$3::interval,
			attempts=event.attempts+1, updated_at=now()
		FROM candidates
		WHERE event.id=candidates.id
		RETURNING event.id,event.aggregate_id,event.aggregate_version,event.event_type,
		          event.payload,event.attempts,event.occurred_at`,
		limit, workerID, intervalString(lease),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	messages := make([]ports.OutboxMessage, 0, limit)
	for rows.Next() {
		var message ports.OutboxMessage
		if err := rows.Scan(&message.ID, &message.AggregateID, &message.AggregateVersion, &message.Type, &message.Payload, &message.Attempts, &message.OccurredAt); err != nil {
			return nil, err
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return messages, nil
}

func (s *Store) MarkPublished(ctx context.Context, id, workerID string, publishedAt time.Time) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox_events SET status='published',published_at=$1,locked_until=NULL,
		worker_id=NULL,last_error=NULL,updated_at=now()
		WHERE id=$2 AND worker_id=$3 AND status='processing'`, publishedAt, id, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ports.ErrNotFound
	}
	return nil
}

func (s *Store) MarkFailed(ctx context.Context, id, workerID, reason string, nextAttempt time.Time, dead bool) error {
	status := "pending"
	if dead {
		status = "dead"
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE outbox_events SET status=$1,next_attempt_at=$2,locked_until=NULL,
		worker_id=NULL,last_error=$3,updated_at=now()
		WHERE id=$4 AND worker_id=$5 AND status='processing'`, status, nextAttempt, reason, id, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ports.ErrNotFound
	}
	return nil
}

const selectOrderSQL = `
	SELECT id,order_number,applicant_id,COALESCE(provider_id::text,''),title,description,
	       status,version,COALESCE(rating,0),COALESCE(review,''),created_at,updated_at,
	       assigned_at,completed_at
	FROM work_orders`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanOrder(row rowScanner) (domain.WorkOrder, error) {
	var order domain.WorkOrder
	err := row.Scan(
		&order.ID, &order.Number, &order.ApplicantID, &order.ProviderID, &order.Title,
		&order.Description, &order.Status, &order.Version, &order.Rating, &order.Review,
		&order.CreatedAt, &order.UpdatedAt, &order.AssignedAt, &order.CompletedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.WorkOrder{}, ports.ErrNotFound
	}
	return order, err
}

func beginIdempotency(ctx context.Context, tx pgx.Tx, key, requestHash string) (domain.WorkOrder, bool, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (key,request_hash,status,expires_at)
		VALUES ($1,$2,'processing',now()+interval '24 hours')
		ON CONFLICT (key) DO NOTHING`, key, requestHash)
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	if tag.RowsAffected() == 1 {
		return domain.WorkOrder{}, false, nil
	}
	var storedHash, status string
	var response []byte
	err = tx.QueryRow(ctx, `SELECT request_hash,status,response FROM idempotency_keys WHERE key=$1`, key).Scan(&storedHash, &status, &response)
	if err != nil {
		return domain.WorkOrder{}, false, err
	}
	if storedHash != requestHash {
		return domain.WorkOrder{}, false, ports.ErrIdempotencyConflict
	}
	if status != "completed" || len(response) == 0 {
		return domain.WorkOrder{}, false, ports.ErrVersionConflict
	}
	var order domain.WorkOrder
	if err := json.Unmarshal(response, &order); err != nil {
		return domain.WorkOrder{}, false, err
	}
	return order, true, nil
}

func completeIdempotency(ctx context.Context, tx pgx.Tx, key string, order domain.WorkOrder) error {
	response, err := json.Marshal(order)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE idempotency_keys SET status='completed',response=$1,updated_at=now() WHERE key=$2`, response, key)
	return err
}

func insertOutbox(ctx context.Context, tx pgx.Tx, event domain.Event) error {
	payload, err := json.Marshal(event.Payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (
			id,aggregate_id,aggregate_version,event_type,payload,status,next_attempt_at,occurred_at
		) VALUES ($1,$2,$3,$4,$5,'pending',now(),$6)`,
		event.ID, event.AggregateID, event.AggregateVersion, event.Type, payload, event.OccurredAt)
	return err
}

func mapPostgresError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ports.ErrVersionConflict
	}
	return err
}

func nullIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func nullIfZero(value int) any {
	if value == 0 {
		return nil
	}
	return value
}

func intervalString(value time.Duration) string {
	return fmt.Sprintf("%f seconds", value.Seconds())
}

func min(a, b int32) int32 {
	if a < b {
		return a
	}
	return b
}
