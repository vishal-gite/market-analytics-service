-- The active epoch is an explicit decision. Bootstrap only registers a scope if it has no incumbent.
CREATE TABLE shadow_scope_authority (
    namespace text NOT NULL,
    logical_scope text NOT NULL,
    projected_scope text NOT NULL UNIQUE,
    reference_mode text NOT NULL CHECK (reference_mode IN ('MANAGED', 'UNMANAGED')),
    PRIMARY KEY (namespace, logical_scope)
);

CREATE FUNCTION shadow_live_scope_eligible(request_scope text, rate_reference text) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT coalesce((
        SELECT CASE a.reference_mode
            WHEN 'MANAGED' THEN h.status = 'AVAILABLE' AND statement_timestamp() < h.valid_until
                AND rate_reference = 'mbdc:' || h.evidence_id
            WHEN 'UNMANAGED' THEN rate_reference IS NOT NULL AND rate_reference NOT LIKE 'mbdc:%'
            ELSE false END
        FROM shadow_scope_authority a
        LEFT JOIN shadow_reference_head h ON h.scope = a.projected_scope
        WHERE a.projected_scope = request_scope
    ), false);
$$;

CREATE OR REPLACE VIEW shadow_chain_latest_eligible AS
SELECT revision.* FROM shadow_chain_latest_revision revision
WHERE revision.peer_count = 1
  AND revision.payload -> 'eligibleForPointInTime' = 'true'::jsonb
  AND shadow_live_scope_eligible(revision.scope, revision.payload #>> '{carryEvidence,rateRef}');

CREATE OR REPLACE FUNCTION shadow_current_contract(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(event_id uuid, current_status text, current_eligible boolean, immutable_payload jsonb)
LANGUAGE sql STABLE STRICT AS $$
    SELECT c.event_id, CASE WHEN c.current_eligible AND NOT available.current THEN 'REFERENCE_OR_SCOPE_UNAVAILABLE'
                           ELSE c.current_status END,
           c.current_eligible AND available.current, c.immutable_payload
    FROM shadow_contract_without_live_reference_gate(request_scope, request_policy, request_contract,
        market_sec, market_ns, knowledge_sec, knowledge_ns) c
    CROSS JOIN LATERAL (
        SELECT shadow_live_scope_eligible(request_scope, c.immutable_payload #>> '{carry,rateRef}') AS current
    ) available;
$$;
