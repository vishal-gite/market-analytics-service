ALTER TABLE shadow_reference_withdrawal
    ADD COLUMN correction jsonb,
    ADD COLUMN correction_known_second bigint,
    ADD COLUMN correction_known_nano integer,
    ADD CONSTRAINT shadow_reference_correction_clock CHECK (
        (correction IS NULL AND correction_known_second IS NULL AND correction_known_nano IS NULL)
        OR (correction IS NOT NULL AND correction_known_second IS NOT NULL
            AND correction_known_nano IS NOT NULL AND correction_known_nano BETWEEN 0 AND 999999999));

CREATE INDEX shadow_reference_evidence_content ON shadow_reference_evidence (scope, content_id, acquired_at DESC, evidence_id);

CREATE FUNCTION shadow_reference_corrected(request_scope text, reference_id text, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT EXISTS (
        SELECT 1 FROM shadow_reference_evidence used
        JOIN shadow_reference_evidence revoked ON (revoked.scope, revoked.content_id) = (used.scope, used.content_id)
        JOIN shadow_reference_withdrawal w ON (w.scope, w.evidence_id) = (revoked.scope, revoked.evidence_id)
        WHERE used.scope = request_scope AND used.evidence_id = substr(reference_id, 6) AND reference_id LIKE 'mbdc:%'
          AND (w.correction_known_second, w.correction_known_nano) <= (knowledge_sec, knowledge_ns));
$$;

CREATE FUNCTION shadow_chain_reference_corrected(request_scope text, chain_payload jsonb, knowledge_sec bigint, knowledge_ns integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT EXISTS (
        SELECT 1 FROM (
            SELECT chain_payload #>> '{carryEvidence,rateRef}' AS reference_id
            UNION ALL
            SELECT a.value #>> '{baselineCarry,rateRef}'
            FROM jsonb_array_elements(coalesce(nullif(chain_payload #> '{payload,attributions}', 'null'::jsonb), '[]'::jsonb)) a
        ) dependency
        WHERE shadow_reference_corrected(request_scope, dependency.reference_id, knowledge_sec, knowledge_ns))
    OR EXISTS (
        SELECT 1
        FROM jsonb_array_elements(coalesce(nullif(chain_payload #> '{payload,attributions}', 'null'::jsonb), '[]'::jsonb)) a
        JOIN shadow_chain_observation successor ON successor.supersedes_event_id =
            CASE WHEN a.value ->> 'baselineChainEventId' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                 THEN (a.value ->> 'baselineChainEventId')::uuid END
        WHERE successor.scope = request_scope AND (successor.knowledge_second, successor.knowledge_nano) <= (knowledge_sec, knowledge_ns)
          AND successor.payload -> 'revisionAuthority' IS DISTINCT FROM 'null'::jsonb
          AND successor.payload ? 'revisionAuthority');
$$;

CREATE OR REPLACE VIEW shadow_chain_latest_eligible AS
SELECT revision.* FROM shadow_chain_latest_revision revision
CROSS JOIN LATERAL (SELECT extract(epoch FROM statement_timestamp()) AS seconds) current_time_cut
WHERE revision.peer_count = 1 AND revision.payload -> 'eligibleForPointInTime' = 'true'::jsonb
  AND shadow_live_scope_eligible(revision.scope, revision.payload #>> '{carryEvidence,rateRef}')
  AND NOT shadow_chain_reference_corrected(revision.scope, revision.payload, floor(current_time_cut.seconds)::bigint,
      ((current_time_cut.seconds - floor(current_time_cut.seconds)) * 1000000000)::integer);

-- A known correction fences eligible historical heads even when the task cannot reconstruct the old inputs.
-- Rank before applying the fence so unavailable inputs cannot select an older eligible cut.
CREATE OR REPLACE FUNCTION shadow_chain_as_of(request_scope text, request_policy text, market_sec bigint, market_ns integer,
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
    ), selected AS (
        SELECT c.*, count(*) OVER () AS peers FROM candidates c JOIN (SELECT * FROM candidates
            ORDER BY market_second DESC, market_nano DESC, knowledge_second DESC, knowledge_nano DESC LIMIT 1) head
            USING (market_second, market_nano, knowledge_second, knowledge_nano)
    )
    SELECT c.* FROM candidates c JOIN selected s ON s.event_id = c.event_id
    WHERE s.peers > 1 OR (c.payload -> 'eligibleForPointInTime') IS DISTINCT FROM 'true'::jsonb
        OR NOT shadow_chain_reference_corrected(c.scope, c.payload, knowledge_sec, knowledge_ns);
$$;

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
          WHERE shadow_reference_corrected(request_scope, r.value, knowledge_sec, knowledge_ns));
$$;
