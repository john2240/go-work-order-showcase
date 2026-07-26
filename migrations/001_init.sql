BEGIN;

CREATE TABLE IF NOT EXISTS work_orders (
    id UUID PRIMARY KEY,
    order_number VARCHAR(40) NOT NULL UNIQUE,
    applicant_id UUID NOT NULL,
    provider_id UUID,
    title VARCHAR(200) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status VARCHAR(20) NOT NULL CHECK (
        status IN ('pending', 'assigned', 'accepted', 'processing', 'completed', 'reviewed')
    ),
    version BIGINT NOT NULL CHECK (version > 0),
    rating SMALLINT CHECK (rating BETWEEN 1 AND 5),
    review TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    assigned_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_work_orders_applicant_created
    ON work_orders (applicant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_work_orders_provider_status_updated
    ON work_orders (provider_id, status, updated_at DESC)
    WHERE provider_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_work_orders_status_created
    ON work_orders (status, created_at DESC);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    key VARCHAR(160) PRIMARY KEY,
    request_hash CHAR(64) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('processing', 'completed')),
    response JSONB,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    aggregate_version BIGINT NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('pending', 'processing', 'published', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ,
    worker_id UUID,
    published_at TIMESTAMPTZ,
    last_error TEXT,
    occurred_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (aggregate_id, aggregate_version)
);

CREATE INDEX IF NOT EXISTS idx_outbox_events_claim
    ON outbox_events (next_attempt_at, occurred_at)
    WHERE status IN ('pending', 'processing');
CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate
    ON outbox_events (aggregate_id, aggregate_version);

COMMIT;
