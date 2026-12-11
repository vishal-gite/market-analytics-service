-- Exact-cut assembly of live-eligible slices with maturity-specific carry evidence.
CREATE FUNCTION shadow_current_exact_cut_term_structure(request_scopes text[], request_policy text,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(expiry text, chain_event_id uuid, atm_iv numeric, total_variance numeric,
              origin text, adjacent_iv_difference numeric) LANGUAGE sql STABLE STRICT AS $$
    WITH requested AS MATERIALIZED (
        SELECT DISTINCT unnest(request_scopes) AS scope WHERE cardinality(request_scopes) BETWEEN 2 AND 16
    ), slices AS MATERIALIZED (
        SELECT r.scope, c.event_id, m.expiry AS maturity, m.expiry_second, m.expiry_nano,
            c.payload #> '{payload,localAtm}' AS atm,
            jsonb_build_array(c.payload #> '{payload,underlying}', c.payload #> '{payload,exchange}',
                c.payload #> '{payload,segment}', c.payload #> '{payload,spotContext,observationId}',
                c.payload -> 'referenceSnapshotId', c.payload -> 'formulaVersion', c.payload -> 'topologyEpoch',
                c.payload #> '{carryEvidence,yieldRef}', c.payload #> '{carryEvidence,yield}') AS context_identity
        FROM requested r
        JOIN shadow_chain_latest_eligible c ON c.scope = r.scope AND c.policy_id = request_policy
        CROSS JOIN LATERAL (SELECT c.payload #>> '{payload,expiry}' AS expiry) raw
        CROSS JOIN LATERAL (
            SELECT raw.expiry,
                extract(epoch from regexp_replace(raw.expiry, '\.[0-9]+Z$', 'Z')::timestamptz)::bigint AS expiry_second,
                rpad(coalesce(substring(raw.expiry from '\.([0-9]{1,9})Z$'), ''), 9, '0')::integer AS expiry_nano
        ) m
        WHERE (c.market_second, c.market_nano, c.knowledge_second, c.knowledge_nano)
                = (market_sec, market_ns, knowledge_sec, knowledge_ns)
          AND c.payload #>> '{payload,spotContext,observationId}' IS NOT NULL
          AND c.payload #>> '{carryEvidence,rateRef}' IS NOT NULL
          AND c.payload #>> '{carryEvidence,yieldRef}' IS NOT NULL
          AND c.payload #>> '{payload,localAtm,volatility}' IS NOT NULL
          AND c.payload #>> '{payload,localAtm,variance}' IS NOT NULL
          AND extract(epoch from statement_timestamp()) < m.expiry_second + m.expiry_nano / 1000000000.0
    ), complete AS (
        SELECT count(*) = cardinality(request_scopes) AND count(DISTINCT scope) = cardinality(request_scopes)
            AND count(DISTINCT (expiry_second, expiry_nano)) = cardinality(request_scopes)
            AND count(DISTINCT context_identity) = 1 AS verified FROM slices
    )
    SELECT s.maturity, s.event_id, (s.atm ->> 'volatility')::numeric, (s.atm ->> 'variance')::numeric,
           s.atm ->> 'origin', (s.atm ->> 'volatility')::numeric
           - lag((s.atm ->> 'volatility')::numeric) OVER (ORDER BY s.expiry_second, s.expiry_nano)
    FROM slices s CROSS JOIN complete c WHERE c.verified ORDER BY s.expiry_second, s.expiry_nano;
$$;
