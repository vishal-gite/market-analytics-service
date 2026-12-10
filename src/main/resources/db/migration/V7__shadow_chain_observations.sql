CREATE TABLE shadow_chain_observation (
    event_id uuid PRIMARY KEY,
    scope text NOT NULL,
    market_second bigint NOT NULL,
    market_nano integer NOT NULL,
    knowledge_second bigint NOT NULL,
    knowledge_nano integer NOT NULL,
    payload jsonb NOT NULL,
    materialized_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX shadow_chain_observation_scope_cut
    ON shadow_chain_observation (scope, market_second DESC, market_nano DESC, knowledge_second DESC, knowledge_nano DESC);

CREATE TABLE shadow_chain_latest (
    scope text PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES shadow_chain_observation(event_id),
    market_second bigint NOT NULL,
    market_nano integer NOT NULL,
    knowledge_second bigint NOT NULL,
    knowledge_nano integer NOT NULL
);
