CREATE INDEX shadow_chain_policy_cut
    ON shadow_chain_observation
    (scope, (payload ->> 'calculationConfigHash'), market_second DESC, market_nano DESC,
     knowledge_second DESC, knowledge_nano DESC, event_id);

-- Two results at the selected cut indicate ambiguity. A consumer must withhold on a tie.
CREATE FUNCTION shadow_chain_as_of(request_scope text, request_policy text, market_sec bigint, market_ns integer,
                                    knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_chain_observation LANGUAGE sql STABLE STRICT AS $$
    WITH candidates AS MATERIALIZED (
        SELECT o.* FROM shadow_chain_observation o
        WHERE o.scope = request_scope AND o.payload ->> 'calculationConfigHash' = request_policy
          AND market_ns BETWEEN 0 AND 999999999 AND knowledge_ns BETWEEN 0 AND 999999999
          AND (o.market_second, o.market_nano) <= (market_sec, market_ns)
          AND (o.knowledge_second, o.knowledge_nano) <= (knowledge_sec, knowledge_ns)
          AND NOT EXISTS (SELECT 1 FROM shadow_chain_observation s WHERE s.supersedes_event_id = o.event_id
                           AND (s.knowledge_second, s.knowledge_nano) <= (knowledge_sec, knowledge_ns))
        ORDER BY o.market_second DESC, o.market_nano DESC, o.knowledge_second DESC, o.knowledge_nano DESC, o.event_id
        LIMIT 2
    )
    SELECT c.* FROM candidates c JOIN (SELECT * FROM candidates
        ORDER BY market_second DESC, market_nano DESC, knowledge_second DESC, knowledge_nano DESC LIMIT 1) head
        USING (market_second, market_nano, knowledge_second, knowledge_nano);
$$;

-- The chain is selected before the leg. A missing leg never falls back to an older chain.
CREATE FUNCTION shadow_contract_as_of(request_scope text, request_policy text, contract uuid,
                                       market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(chain_event_id uuid, chain_revision_id text, contract_payload jsonb, eligible boolean, status text)
LANGUAGE sql STABLE STRICT AS $$
    WITH heads AS MATERIALIZED (
        SELECT * FROM shadow_chain_as_of(request_scope, request_policy, market_sec, market_ns, knowledge_sec, knowledge_ns)
    )
    SELECT h.event_id, h.payload ->> 'revisionId', leg.value,
           leg.value IS NOT NULL AND COALESCE(h.payload -> 'eligibleForPointInTime' = 'true'::jsonb, false),
           CASE WHEN h.payload -> 'payload' = 'null'::jsonb THEN 'UNAVAILABLE'
                WHEN leg.value IS NULL THEN 'MISSING_OBSERVATION'
                WHEN h.payload -> 'eligibleForPointInTime' = 'true'::jsonb THEN 'ELIGIBLE' ELSE 'INELIGIBLE' END
    FROM heads h LEFT JOIN LATERAL (
        SELECT value FROM jsonb_array_elements(COALESCE(h.payload #> '{payload,legs}', '[]'::jsonb))
        WHERE value ->> 'contract' = contract::text LIMIT 1
    ) leg ON true
    WHERE (SELECT count(*) FROM heads) = 1;
$$;
