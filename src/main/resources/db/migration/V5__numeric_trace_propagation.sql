ALTER TABLE analytics_trigger_work
    ADD COLUMN IF NOT EXISTS trace_id VARCHAR(10);

ALTER TABLE analytics_trigger_work
    ADD CONSTRAINT chk_analytics_trigger_work_trace_id
    CHECK (trace_id IS NULL OR trace_id ~ '^[0-9]{10}$');

ALTER TABLE analytics_outbox
    ADD COLUMN IF NOT EXISTS trace_id VARCHAR(10);

ALTER TABLE analytics_outbox
    ADD CONSTRAINT chk_analytics_outbox_trace_id
    CHECK (trace_id IS NULL OR trace_id ~ '^[0-9]{10}$');
