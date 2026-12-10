ALTER TABLE analytics_trigger_work
    ADD COLUMN IF NOT EXISTS traceparent VARCHAR(55),
    ADD COLUMN IF NOT EXISTS tracestate VARCHAR(512);

ALTER TABLE analytics_trigger_work
    ADD CONSTRAINT chk_analytics_trigger_work_traceparent
        CHECK (traceparent IS NULL OR traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'),
    ADD CONSTRAINT chk_analytics_trigger_work_tracestate
        CHECK (tracestate IS NULL OR length(tracestate) <= 512);

ALTER TABLE analytics_outbox
    ADD COLUMN IF NOT EXISTS traceparent VARCHAR(55),
    ADD COLUMN IF NOT EXISTS tracestate VARCHAR(512);

ALTER TABLE analytics_outbox
    ADD CONSTRAINT chk_analytics_outbox_traceparent
        CHECK (traceparent IS NULL OR traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'),
    ADD CONSTRAINT chk_analytics_outbox_tracestate
        CHECK (tracestate IS NULL OR length(tracestate) <= 512);
