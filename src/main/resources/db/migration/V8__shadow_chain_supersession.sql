ALTER TABLE shadow_chain_observation
    ADD COLUMN supersedes_event_id uuid REFERENCES shadow_chain_observation(event_id);

CREATE UNIQUE INDEX shadow_chain_single_successor
    ON shadow_chain_observation (supersedes_event_id)
    WHERE supersedes_event_id IS NOT NULL;
