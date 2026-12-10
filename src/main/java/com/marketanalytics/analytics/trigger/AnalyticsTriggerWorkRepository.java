package com.marketanalytics.analytics.trigger;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class AnalyticsTriggerWorkRepository {

    public record WorkItem(
            long instrumentToken,
            UUID masterVersionId,
            String derivativeKey,
            String underlyingSymbol,
            UUID sourceEventId,
            Instant sourceMarketTimestamp,
            AnalyticsTriggerCoordinator.TriggerReason reason,
            int retryAttempt,
            String traceId,
            String traceparent,
            String tracestate
    ) {
        public WorkItem(long instrumentToken, UUID masterVersionId, String derivativeKey,
                        String underlyingSymbol, UUID sourceEventId, Instant sourceMarketTimestamp,
                        AnalyticsTriggerCoordinator.TriggerReason reason, int retryAttempt) {
            this(instrumentToken, masterVersionId, derivativeKey, underlyingSymbol,
                    sourceEventId, sourceMarketTimestamp, reason, retryAttempt, null, null, null);
        }

        public WorkItem(long instrumentToken, UUID masterVersionId, String derivativeKey,
                        String underlyingSymbol, UUID sourceEventId, Instant sourceMarketTimestamp,
                        AnalyticsTriggerCoordinator.TriggerReason reason, int retryAttempt, String traceId) {
            this(instrumentToken, masterVersionId, derivativeKey, underlyingSymbol,
                    sourceEventId, sourceMarketTimestamp, reason, retryAttempt, traceId, null, null);
        }
    }

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public AnalyticsTriggerWorkRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void enqueue(
            long instrumentToken,
            UUID masterVersionId,
            String derivativeKey,
            String underlyingSymbol,
            UUID sourceEventId,
            Instant sourceMarketTimestamp,
            AnalyticsTriggerCoordinator.TriggerReason reason,
            String traceId,
            String traceparent,
            String tracestate
    ) {
        jdbcTemplate.update("""
                INSERT INTO analytics_trigger_work (
                    instrument_token, master_version_id, derivative_key, underlying_symbol,
                    source_event_id, source_market_timestamp, trigger_reason,
                    trace_id, traceparent, tracestate
                )
                VALUES (
                    :instrumentToken, :masterVersionId, :derivativeKey, :underlyingSymbol,
                    :sourceEventId, :sourceMarketTimestamp, :triggerReason,
                    :traceId, :traceparent, :tracestate
                )
                ON CONFLICT (instrument_token, master_version_id, derivative_key)
                DO UPDATE SET
                    source_event_id = EXCLUDED.source_event_id,
                    source_market_timestamp = EXCLUDED.source_market_timestamp,
                    trigger_reason = EXCLUDED.trigger_reason,
                    trace_id = EXCLUDED.trace_id,
                    traceparent = EXCLUDED.traceparent,
                    tracestate = EXCLUDED.tracestate,
                    retry_attempt = 0,
                    available_at = now(),
                    status = 'PENDING',
                    last_error = NULL,
                    updated_at = now()
                WHERE EXCLUDED.source_market_timestamp >= analytics_trigger_work.source_market_timestamp
                """, new MapSqlParameterSource()
                .addValue("instrumentToken", instrumentToken)
                .addValue("masterVersionId", masterVersionId)
                .addValue("derivativeKey", derivativeKey)
                .addValue("underlyingSymbol", underlyingSymbol)
                .addValue("sourceEventId", sourceEventId)
                .addValue("sourceMarketTimestamp", Timestamp.from(sourceMarketTimestamp))
                .addValue("triggerReason", reason.name())
                .addValue("traceId", traceId)
                .addValue("traceparent", traceparent)
                .addValue("tracestate", tracestate));
    }

    public void enqueue(
            long instrumentToken,
            UUID masterVersionId,
            String derivativeKey,
            String underlyingSymbol,
            UUID sourceEventId,
            Instant sourceMarketTimestamp,
            AnalyticsTriggerCoordinator.TriggerReason reason,
            String traceId
    ) {
        enqueue(instrumentToken, masterVersionId, derivativeKey, underlyingSymbol, sourceEventId,
                sourceMarketTimestamp, reason, traceId, null, null);
    }

    public void enqueue(
            long instrumentToken, UUID masterVersionId, String derivativeKey,
            String underlyingSymbol, UUID sourceEventId, Instant sourceMarketTimestamp,
            AnalyticsTriggerCoordinator.TriggerReason reason
    ) {
        enqueue(instrumentToken, masterVersionId, derivativeKey, underlyingSymbol,
                sourceEventId, sourceMarketTimestamp, reason, null);
    }

    public List<WorkItem> findAvailable(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return jdbcTemplate.query("""
                SELECT instrument_token, master_version_id, derivative_key, underlying_symbol,
                       source_event_id, source_market_timestamp, trigger_reason, retry_attempt,
                       trace_id, traceparent, tracestate
                FROM analytics_trigger_work
                WHERE status = 'PENDING' AND available_at <= now()
                ORDER BY available_at, updated_at
                LIMIT :limit
                """, new MapSqlParameterSource("limit", limit), (rs, rowNum) -> new WorkItem(
                rs.getLong("instrument_token"),
                rs.getObject("master_version_id", UUID.class),
                rs.getString("derivative_key"),
                rs.getString("underlying_symbol"),
                rs.getObject("source_event_id", UUID.class),
                rs.getTimestamp("source_market_timestamp").toInstant(),
                AnalyticsTriggerCoordinator.TriggerReason.valueOf(rs.getString("trigger_reason")),
                rs.getInt("retry_attempt"),
                rs.getString("trace_id"),
                rs.getString("traceparent"),
                rs.getString("tracestate")
        ));
    }

    public boolean markCompletedIfCurrent(WorkItem item) {
        return jdbcTemplate.update("""
                DELETE FROM analytics_trigger_work
                WHERE instrument_token = :instrumentToken
                  AND master_version_id = :masterVersionId
                  AND derivative_key = :derivativeKey
                  AND source_event_id = :sourceEventId
                """, keyParameters(item).addValue("sourceEventId", item.sourceEventId())) > 0;
    }

    public boolean deferIfCurrent(WorkItem item, Duration delay, String error) {
        return jdbcTemplate.update("""
                UPDATE analytics_trigger_work
                SET retry_attempt = retry_attempt + 1,
                    available_at = :availableAt,
                    last_error = :lastError,
                    updated_at = now()
                WHERE instrument_token = :instrumentToken
                  AND master_version_id = :masterVersionId
                  AND derivative_key = :derivativeKey
                  AND source_event_id = :sourceEventId
                  AND status = 'PENDING'
                """, keyParameters(item)
                .addValue("sourceEventId", item.sourceEventId())
                .addValue("availableAt", Timestamp.from(Instant.now().plus(delay)))
                .addValue("lastError", error)) > 0;
    }

    public boolean markObsoleteIfCurrent(WorkItem item, String reason) {
        return jdbcTemplate.update("""
                UPDATE analytics_trigger_work
                SET status = 'OBSOLETE', last_error = :lastError, updated_at = now()
                WHERE instrument_token = :instrumentToken
                  AND master_version_id = :masterVersionId
                  AND derivative_key = :derivativeKey
                  AND source_event_id = :sourceEventId
                  AND status = 'PENDING'
                """, keyParameters(item)
                .addValue("sourceEventId", item.sourceEventId())
                .addValue("lastError", reason)) > 0;
    }

    private MapSqlParameterSource keyParameters(WorkItem item) {
        return new MapSqlParameterSource()
                .addValue("instrumentToken", item.instrumentToken())
                .addValue("masterVersionId", item.masterVersionId())
                .addValue("derivativeKey", item.derivativeKey());
    }
}
