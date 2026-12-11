CREATE TABLE shadow_reference_evidence (
    scope text NOT NULL,
    evidence_id text NOT NULL,
    content_id text NOT NULL,
    acquired_at timestamptz NOT NULL,
    evidence jsonb NOT NULL,
    PRIMARY KEY (scope, evidence_id)
);

CREATE TABLE shadow_reference_head (
    scope text PRIMARY KEY,
    evidence_id text,
    last_verified_id text,
    checked_at timestamptz,
    valid_until timestamptz,
    requested_at timestamptz,
    status text NOT NULL,
    FOREIGN KEY (scope, evidence_id) REFERENCES shadow_reference_evidence (scope, evidence_id),
    FOREIGN KEY (scope, last_verified_id) REFERENCES shadow_reference_evidence (scope, evidence_id),
    CHECK ((status = 'AVAILABLE') = (evidence_id IS NOT NULL AND valid_until IS NOT NULL))
);

CREATE TABLE shadow_reference_withdrawal (
    scope text NOT NULL,
    evidence_id text NOT NULL,
    reason text NOT NULL,
    known_at timestamptz NOT NULL,
    retry_at timestamptz NOT NULL,
    published_at timestamptz,
    PRIMARY KEY (scope, evidence_id),
    FOREIGN KEY (scope, evidence_id) REFERENCES shadow_reference_evidence (scope, evidence_id)
);

CREATE INDEX shadow_reference_withdrawal_pending ON shadow_reference_withdrawal (retry_at)
    WHERE published_at IS NULL;

CREATE OR REPLACE VIEW shadow_chain_latest_eligible AS
SELECT revision.* FROM shadow_chain_latest_revision revision
LEFT JOIN shadow_reference_head h ON h.scope = revision.scope
WHERE revision.peer_count = 1
  AND revision.payload -> 'eligibleForPointInTime' = 'true'::jsonb
  AND (h.scope IS NULL OR (h.status = 'AVAILABLE' AND statement_timestamp() < h.valid_until
       AND revision.payload #>> '{carryEvidence,rateRef}' = 'mbdc:' || h.evidence_id));

ALTER FUNCTION shadow_current_contract(text, text, uuid, bigint, integer, bigint, integer)
    RENAME TO shadow_contract_without_live_reference_gate;

CREATE FUNCTION shadow_current_contract(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(event_id uuid, current_status text, current_eligible boolean, immutable_payload jsonb)
LANGUAGE sql STABLE STRICT AS $$
    SELECT c.event_id, CASE WHEN c.current_eligible AND NOT checked.eligible
                          THEN 'REFERENCE_UNAVAILABLE_OR_SUPERSEDED' ELSE c.current_status END,
           c.current_eligible AND checked.eligible, c.immutable_payload
    FROM shadow_contract_without_live_reference_gate(request_scope, request_policy, request_contract,
        market_sec, market_ns, knowledge_sec, knowledge_ns) c
    LEFT JOIN shadow_reference_head h ON h.scope = request_scope
    CROSS JOIN LATERAL (
        SELECT h.scope IS NULL OR coalesce(h.status = 'AVAILABLE' AND statement_timestamp() < h.valid_until
            AND c.immutable_payload #>> '{carry,rateRef}' = 'mbdc:' || h.evidence_id, false) AS eligible
    ) checked;
$$;
