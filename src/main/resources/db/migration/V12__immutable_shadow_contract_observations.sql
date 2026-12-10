CREATE TABLE shadow_contract_observation (
    event_id uuid PRIMARY KEY,
    chain_event_id uuid NOT NULL,
    contract_id uuid NOT NULL,
    policy_id text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    first_record_offset bigint NOT NULL CHECK (first_record_offset >= 0),
    payload jsonb NOT NULL,
    UNIQUE (chain_event_id, contract_id),
    UNIQUE (topic, partition_id, first_record_offset)
);

-- Parent and child are separate consumer groups so either projection can arrive first.
CREATE INDEX shadow_contract_observed_prefix ON shadow_contract_observation
    (topic, partition_id, contract_id, policy_id, first_record_offset DESC);

CREATE TABLE shadow_contract_projection_progress (
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    starts_at_zero boolean NOT NULL,
    projected_next_offset bigint NOT NULL CHECK (projected_next_offset >= 0),
    PRIMARY KEY (topic, partition_id)
);

CREATE FUNCTION shadow_immutable_contract_as_of(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_contract_observation LANGUAGE sql STABLE STRICT AS $$
    WITH heads AS MATERIALIZED (
        SELECT * FROM shadow_chain_as_of(request_scope, request_policy, market_sec, market_ns, knowledge_sec, knowledge_ns)
    )
    SELECT c.* FROM heads h JOIN shadow_contract_observation c ON c.chain_event_id = h.event_id
    WHERE (SELECT count(*) FROM heads) = 1 AND c.contract_id = request_contract AND c.policy_id = request_policy
      AND c.payload ->> 'chainRevisionId' = h.payload ->> 'revisionId';
$$;

-- Caller supplies the observed read-committed exclusive position of this exact topic incarnation.
-- A null position or two candidates at the selected cut must be treated as unknown/ambiguous.
CREATE FUNCTION shadow_contract_at_observed_prefix(request_scope text, request_topic text, request_partition integer,
    exclusive_offset bigint, request_contract uuid, request_policy text)
RETURNS SETOF shadow_contract_observation LANGUAGE sql STABLE STRICT AS $$
    WITH candidates AS MATERIALIZED (
        SELECT c AS row_value, h.market_second, h.market_nano, h.knowledge_second, h.knowledge_nano
        FROM shadow_contract_observation c JOIN shadow_chain_observation h ON h.event_id = c.chain_event_id
        WHERE h.scope = request_scope AND c.topic = request_topic AND c.partition_id = request_partition
          AND c.contract_id = request_contract AND c.policy_id = request_policy
          AND c.first_record_offset < exclusive_offset
          AND c.payload ->> 'chainRevisionId' = h.payload ->> 'revisionId'
          AND EXISTS (SELECT 1 FROM shadow_contract_projection_progress p WHERE p.topic = request_topic
                      AND p.partition_id = request_partition AND p.starts_at_zero
                      AND p.projected_next_offset >= exclusive_offset)
          AND NOT EXISTS (
              SELECT 1 FROM shadow_contract_observation unverified LEFT JOIN shadow_chain_observation parent
                  ON parent.event_id = unverified.chain_event_id
              WHERE unverified.topic = request_topic AND unverified.partition_id = request_partition
                AND unverified.contract_id = request_contract AND unverified.policy_id = request_policy
                AND unverified.first_record_offset < exclusive_offset
                AND (parent.event_id IS NULL OR parent.payload ->> 'revisionId'
                     IS DISTINCT FROM unverified.payload ->> 'chainRevisionId')
          )
          AND NOT EXISTS (
              SELECT 1 FROM shadow_chain_observation s JOIN shadow_contract_observation sc
                  ON sc.chain_event_id = s.event_id AND sc.contract_id = c.contract_id
              WHERE s.supersedes_event_id = h.event_id AND sc.topic = request_topic
                AND sc.partition_id = request_partition AND sc.first_record_offset < exclusive_offset
                AND sc.policy_id = request_policy AND sc.payload ->> 'chainRevisionId' = s.payload ->> 'revisionId'
          )
        ORDER BY h.market_second DESC, h.market_nano DESC, h.knowledge_second DESC, h.knowledge_nano DESC, c.event_id
        LIMIT 2
    )
    SELECT (c.row_value).* FROM candidates c JOIN (SELECT * FROM candidates
        ORDER BY market_second DESC, market_nano DESC, knowledge_second DESC, knowledge_nano DESC LIMIT 1) head
        USING (market_second, market_nano, knowledge_second, knowledge_nano);
$$;
