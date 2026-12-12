CREATE INDEX shadow_reference_evidence_rate_date
    ON shadow_reference_evidence (scope, (evidence #>> '{rate,observationDate}') DESC,
        ((evidence #>> '{rate,revision}')::integer) DESC, acquired_at DESC, evidence_id);

CREATE OR REPLACE FUNCTION shadow_immutable_contract_as_of(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS SETOF shadow_contract_observation LANGUAGE sql STABLE STRICT AS $$
    WITH heads AS MATERIALIZED (
        SELECT * FROM shadow_chain_as_of(request_scope, request_policy, market_sec, market_ns, knowledge_sec, knowledge_ns)
    )
    SELECT c.* FROM heads h JOIN shadow_contract_observation c ON c.chain_event_id = h.event_id
    WHERE (SELECT count(*) FROM heads) = 1 AND c.contract_id = request_contract AND c.policy_id = request_policy
      AND c.payload ->> 'chainRevisionId' = h.payload ->> 'revisionId'
      AND NOT EXISTS (
          SELECT 1 FROM jsonb_array_elements_text(coalesce(nullif(c.payload #> '{ivHistory,inputRateReferences}', 'null'::jsonb), '[]'::jsonb)) r
          WHERE shadow_reference_corrected(request_scope, r.value, knowledge_sec, knowledge_ns))
      AND NOT EXISTS (
          SELECT 1
          FROM jsonb_array_elements_text(coalesce(nullif(c.payload #> '{ivHistory,inputChainEvents}', 'null'::jsonb), '[]'::jsonb)) r
          JOIN shadow_chain_observation successor ON successor.supersedes_event_id =
              CASE WHEN r.value ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN r.value::uuid END
          WHERE successor.scope = request_scope AND (successor.knowledge_second, successor.knowledge_nano) <= (knowledge_sec, knowledge_ns)
            AND successor.payload -> 'revisionAuthority' IS NOT NULL
            AND successor.payload -> 'revisionAuthority' <> 'null'::jsonb
            AND (successor.payload #>> '{revisionAuthority,dependenciesOnly}' IS DISTINCT FROM 'true'
                 OR successor.payload -> 'eligibleForPointInTime' IS DISTINCT FROM 'true'::jsonb));
$$;
