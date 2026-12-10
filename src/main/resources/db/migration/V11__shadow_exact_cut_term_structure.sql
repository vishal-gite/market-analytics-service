-- Assemble only exact-cut, same-context slices. Missing or ambiguous heads return no term structure.
CREATE FUNCTION shadow_exact_cut_term_structure(request_scopes text[], request_policy text, market_sec bigint,
                                                market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(expiry text, chain_event_id uuid, atm_iv numeric, total_variance numeric, origin text,
              adjacent_iv_difference numeric) LANGUAGE sql STABLE STRICT AS $$
    WITH requested AS MATERIALIZED (
        SELECT DISTINCT scope FROM unnest(request_scopes) scope WHERE cardinality(request_scopes) BETWEEN 2 AND 16
    ), slices AS MATERIALIZED (
        SELECT requested.scope, o.event_id, o.payload #>> '{payload,expiry}' AS expiry,
               o.payload #> '{payload,localAtm}' AS atm,
               jsonb_build_array(o.payload #> '{payload,underlying}', o.payload #> '{payload,exchange}',
                   o.payload #> '{payload,segment}', o.payload #> '{payload,spotContext,observationId}',
                   o.payload -> 'referenceSnapshotId', o.payload -> 'formulaVersion', o.payload -> 'topologyEpoch',
                   o.payload -> 'carryEvidence') AS context_identity
        FROM requested CROSS JOIN LATERAL (
            SELECT head.*, count(*) OVER () AS peers FROM
                shadow_chain_as_of(requested.scope, request_policy, market_sec, market_ns, knowledge_sec, knowledge_ns) head
        ) o
        WHERE o.peers = 1 AND (o.market_second, o.market_nano, o.knowledge_second, o.knowledge_nano) =
              (market_sec, market_ns, knowledge_sec, knowledge_ns)
          AND o.payload -> 'eligibleForPointInTime' = 'true'::jsonb
          AND o.payload #>> '{payload,spotContext,observationId}' IS NOT NULL
          AND jsonb_typeof(o.payload -> 'carryEvidence') = 'object'
          AND jsonb_typeof(o.payload #> '{payload,localAtm}') = 'object'
    ), coherent AS (
        SELECT count(*) = cardinality(request_scopes) AND count(DISTINCT scope) = cardinality(request_scopes)
            AND count(DISTINCT expiry::timestamptz) = cardinality(request_scopes)
            AND count(DISTINCT context_identity) = 1 AS verified
        FROM slices
    )
    SELECT s.expiry, s.event_id, (s.atm ->> 'volatility')::numeric, (s.atm ->> 'variance')::numeric,
           s.atm ->> 'origin', (s.atm ->> 'volatility')::numeric
               - lag((s.atm ->> 'volatility')::numeric) OVER (ORDER BY s.expiry::timestamptz)
    FROM slices s CROSS JOIN coherent c WHERE c.verified ORDER BY s.expiry::timestamptz;
$$;
