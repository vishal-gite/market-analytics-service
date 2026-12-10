-- Expose heads independently from the compatibility latest-payload table.
CREATE VIEW shadow_chain_revision_heads AS
SELECT observation.*,
       observation.payload ->> 'calculationConfigHash' AS policy_id
FROM shadow_chain_observation observation
WHERE NOT EXISTS (
    SELECT 1 FROM shadow_chain_observation successor
    WHERE successor.supersedes_event_id = observation.event_id
);

CREATE VIEW shadow_chain_latest_revision AS
SELECT ranked.* FROM (
    SELECT head.*,
           rank() OVER (PARTITION BY scope, policy_id
               ORDER BY market_second DESC, market_nano DESC, knowledge_second DESC, knowledge_nano DESC) AS cut_rank,
           count(*) OVER (PARTITION BY scope, policy_id, market_second, market_nano, knowledge_second, knowledge_nano) AS peer_count
    FROM shadow_chain_revision_heads head
) ranked
WHERE cut_rank = 1;

CREATE VIEW shadow_chain_latest_eligible AS
SELECT * FROM shadow_chain_latest_revision
WHERE peer_count = 1
    AND payload -> 'eligibleForPointInTime' = 'true'::jsonb;
