CREATE TABLE IF NOT EXISTS analytics_outbox (
    event_id UUID PRIMARY KEY,
    topic VARCHAR(128) NOT NULL,
    partition_key VARCHAR(256) NOT NULL,
    payload_json JSONB NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_analytics_outbox_pending
    ON analytics_outbox (available_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_analytics_outbox_stale_processing
    ON analytics_outbox (locked_at)
    WHERE status = 'PROCESSING';
