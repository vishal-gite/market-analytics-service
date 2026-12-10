CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS analytics_pricing_snapshot (
                                                          time TIMESTAMPTZ NOT NULL,
                                                          instrument_token BIGINT NOT NULL,
                                                          model_type VARCHAR(32) NOT NULL,
    theoretical_price NUMERIC(12, 4) NOT NULL,
    market_price NUMERIC(12, 4) NOT NULL,
    price_source VARCHAR(16) NOT NULL,
    implied_volatility DOUBLE PRECISION,
    iv_convergence_status VARCHAR(32) NOT NULL,
    iv_iterations INT NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, instrument_token)
    );
SELECT create_hypertable('analytics_pricing_snapshot', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS analytics_greeks_snapshot (
                                                         time TIMESTAMPTZ NOT NULL,
                                                         instrument_token BIGINT NOT NULL,
                                                         delta DOUBLE PRECISION NOT NULL,
                                                         gamma DOUBLE PRECISION NOT NULL,
                                                         theta_per_day DOUBLE PRECISION NOT NULL,
                                                         vega_per_iv_point DOUBLE PRECISION NOT NULL,
                                                         rho DOUBLE PRECISION NOT NULL,
                                                         calculated_at TIMESTAMPTZ NOT NULL,
                                                         PRIMARY KEY (time, instrument_token)
    );
SELECT create_hypertable('analytics_greeks_snapshot', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS analytics_liquidity_snapshot (
                                                            time TIMESTAMPTZ NOT NULL,
                                                            instrument_token BIGINT NOT NULL,
                                                            absolute_spread NUMERIC(12, 4),
    relative_spread_pct DOUBLE PRECISION,
    quality_status VARCHAR(32) NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, instrument_token)
    );
SELECT create_hypertable('analytics_liquidity_snapshot', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS analytics_underlying_snapshot (
                                                             time TIMESTAMPTZ NOT NULL,
                                                             underlying_symbol VARCHAR(16) NOT NULL,
    timeframe_code VARCHAR(8) NOT NULL,
    window_periods INT NOT NULL,
    realized_volatility DOUBLE PRECISION NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, underlying_symbol, timeframe_code, window_periods)
    );
SELECT create_hypertable('analytics_underlying_snapshot', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS analytics_volatility_surface (
                                                            time TIMESTAMPTZ NOT NULL,
                                                            underlying_symbol VARCHAR(16) NOT NULL,
    expiry_date DATE NOT NULL,
    atm_iv DOUBLE PRECISION,
    surface_json JSONB,
    calculated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, underlying_symbol, expiry_date)
    );
SELECT create_hypertable('analytics_volatility_surface', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS analytics_option_chain_snapshot (
                                                               time TIMESTAMPTZ NOT NULL,
                                                               underlying_symbol VARCHAR(16) NOT NULL,
    expiry_date DATE NOT NULL,
    pcr_oi DOUBLE PRECISION,
    max_pain NUMERIC(12, 4),
    chain_json JSONB,
    calculated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (time, underlying_symbol, expiry_date)
    );
SELECT create_hypertable('analytics_option_chain_snapshot', 'time', if_not_exists => TRUE);