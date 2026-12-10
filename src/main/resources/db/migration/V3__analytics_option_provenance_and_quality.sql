ALTER TABLE analytics_pricing_snapshot
    ADD COLUMN IF NOT EXISTS underlying_symbol VARCHAR(32),
    ADD COLUMN IF NOT EXISTS trading_symbol VARCHAR(64),
    ADD COLUMN IF NOT EXISTS exchange VARCHAR(16),
    ADD COLUMN IF NOT EXISTS strike NUMERIC(18, 6),
    ADD COLUMN IF NOT EXISTS option_type VARCHAR(2),
    ADD COLUMN IF NOT EXISTS expiry_date DATE,
    ADD COLUMN IF NOT EXISTS source_event_timestamp TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS source_received_timestamp TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS source_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS instrument_identity_json JSONB,
    ADD COLUMN IF NOT EXISTS quality_status VARCHAR(32),
    ADD COLUMN IF NOT EXISTS quality_json JSONB,
    ADD COLUMN IF NOT EXISTS model_version VARCHAR(64);

ALTER TABLE analytics_greeks_snapshot
    ADD COLUMN IF NOT EXISTS underlying_symbol VARCHAR(32),
    ADD COLUMN IF NOT EXISTS trading_symbol VARCHAR(64),
    ADD COLUMN IF NOT EXISTS exchange VARCHAR(16),
    ADD COLUMN IF NOT EXISTS strike NUMERIC(18, 6),
    ADD COLUMN IF NOT EXISTS option_type VARCHAR(2),
    ADD COLUMN IF NOT EXISTS expiry_date DATE,
    ADD COLUMN IF NOT EXISTS source_event_timestamp TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS source_received_timestamp TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS source_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS instrument_identity_json JSONB,
    ADD COLUMN IF NOT EXISTS quality_status VARCHAR(32),
    ADD COLUMN IF NOT EXISTS quality_json JSONB,
    ADD COLUMN IF NOT EXISTS model_type VARCHAR(32),
    ADD COLUMN IF NOT EXISTS model_version VARCHAR(64);

CREATE INDEX IF NOT EXISTS idx_analytics_pricing_contract_time
    ON analytics_pricing_snapshot (underlying_symbol, expiry_date, strike, option_type, time DESC);

CREATE INDEX IF NOT EXISTS idx_analytics_greeks_contract_time
    ON analytics_greeks_snapshot (underlying_symbol, expiry_date, strike, option_type, time DESC);
