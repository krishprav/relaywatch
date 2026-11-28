CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    scenario TEXT NOT NULL CHECK (scenario IN ('ok', 'transient', 'rejected')),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'failed')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND 4),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS events_pending_due_idx ON events (next_attempt_at, id) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS events_created_idx ON events (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS attempts (
    event_id UUID NOT NULL REFERENCES events(id),
    number INTEGER NOT NULL CHECK (number > 0),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    status_code INTEGER,
    duration_ms INTEGER NOT NULL CHECK (duration_ms >= 0),
    error TEXT,
    PRIMARY KEY (event_id, number)
);

CREATE TABLE IF NOT EXISTS receipts (
    event_id UUID PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
