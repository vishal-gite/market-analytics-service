CREATE TABLE IF NOT EXISTS analytics_trigger_work (
    instrument_token BIGINT NOT NULL,
    master_version_id UUID NOT NULL,
    derivative_key VARCHAR(512) NOT NULL,
    underlying_symbol VARCHAR(64) NOT NULL,
    source_event_id UUID NOT NULL,
    source_market_timestamp TIMESTAMPTZ NOT NULL,
    trigger_reason VARCHAR(32) NOT NULL,
    retry_attempt INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    PRIMARY KEY (instrument_token, master_version_id, derivative_key),
    CONSTRAINT chk_analytics_trigger_work_status
        CHECK (status IN ('PENDING', 'OBSOLETE'))
);

CREATE INDEX IF NOT EXISTS idx_analytics_trigger_work_available
    ON analytics_trigger_work (available_at, updated_at)
    WHERE status = 'PENDING';
