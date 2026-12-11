-- Separate selection eligibility from the immutable payload and its original cut eligibility.
CREATE FUNCTION shadow_current_contract(request_scope text, request_policy text, request_contract uuid,
    market_sec bigint, market_ns integer, knowledge_sec bigint, knowledge_ns integer)
RETURNS TABLE(event_id uuid, current_status text, current_eligible boolean, immutable_payload jsonb)
LANGUAGE sql STABLE STRICT AS $$
    WITH selected AS (
        SELECT c.*, h.payload -> 'eligibleForPointInTime' = 'true'::jsonb AS parent_eligible,
               c.payload ->> 'expiry' AS exact_expiry
        FROM shadow_immutable_contract_as_of(request_scope, request_policy, request_contract,
            market_sec, market_ns, knowledge_sec, knowledge_ns) c
        JOIN shadow_chain_observation h ON h.event_id = c.chain_event_id
        WHERE (knowledge_sec, knowledge_ns) >= (market_sec, market_ns)
    ), classified AS (
        SELECT s.*, CASE
            WHEN exact_expiry IS NULL THEN 'EXPIRY_UNVERIFIED'
            WHEN (market_sec, market_ns) >= (
                extract(epoch from regexp_replace(exact_expiry, '\.[0-9]+Z$', 'Z')::timestamptz)::bigint,
                rpad(coalesce(substring(exact_expiry from '\.([0-9]{1,9})Z$'), ''), 9, '0')::integer)
                THEN 'EXPIRED'
            WHEN parent_eligible AND payload -> 'eligibleForPointInTime' = 'true'::jsonb THEN 'ELIGIBLE'
            WHEN payload ->> 'status' = 'ELIGIBLE' THEN 'INELIGIBLE'
            ELSE coalesce(payload ->> 'status', 'UNAVAILABLE') END AS status
        FROM selected s
    )
    SELECT classified.event_id, status, status = 'ELIGIBLE', payload FROM classified;
$$;
