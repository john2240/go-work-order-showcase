package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/john2240/go-work-order-showcase/internal/ports"
)

func (s *Store) Enqueue(ctx context.Context, id, eventType string, payload []byte) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO inbox_events (id, event_type, payload, status)
		VALUES ($1, $2, $3, 'pending')
		ON CONFLICT (id) DO NOTHING`, id, eventType, payload)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) ClaimInbox(ctx context.Context, workerID string, limit int, lease time.Duration) ([]ports.InboxMessage, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT id FROM inbox_events
			WHERE next_attempt_at <= now()
			  AND (status='pending' OR (status='processing' AND locked_until < now()))
			ORDER BY received_at
			FOR UPDATE SKIP LOCKED
			LIMIT $1
		)
		UPDATE inbox_events AS event SET
			status='processing', worker_id=$2, locked_until=now()+$3::interval,
			attempts=event.attempts+1, updated_at=now()
		FROM candidates
		WHERE event.id=candidates.id
		RETURNING event.id,event.event_type,event.payload,event.attempts,event.received_at`,
		limit, workerID, intervalString(lease),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	messages := make([]ports.InboxMessage, 0, limit)
	for rows.Next() {
		var message ports.InboxMessage
		if err := rows.Scan(&message.ID, &message.Type, &message.Payload, &message.Attempts, &message.ReceivedAt); err != nil {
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

func (s *Store) MarkProcessed(ctx context.Context, id, workerID string, processedAt time.Time) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE inbox_events SET status='processed',processed_at=$1,locked_until=NULL,
		worker_id=NULL,last_error=NULL,updated_at=now()
		WHERE id=$2 AND worker_id=$3 AND status='processing'`, processedAt, id, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ports.ErrNotFound
	}
	return nil
}

func (s *Store) MarkInboxFailed(ctx context.Context, id, workerID, reason string, nextAttempt time.Time, dead bool) error {
	status := "pending"
	if dead {
		status = "dead"
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE inbox_events SET status=$1,next_attempt_at=$2,locked_until=NULL,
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
