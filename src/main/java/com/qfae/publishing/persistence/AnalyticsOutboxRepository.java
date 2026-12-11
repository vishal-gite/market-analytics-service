package com.qfae.publishing.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.publishing.model.AnalyticsEventEnvelope;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

@Repository
public class AnalyticsOutboxRepository {

    public record OutboxMessage(
            UUID eventId,
            String topic,
            String partitionKey,
            String payloadJson,
            int attemptCount,
            String traceId,
            String traceparent,
            String tracestate,
            Instant lockedAt
    ) {
        public OutboxMessage(UUID eventId, String topic, String partitionKey, String payloadJson,
                             int attemptCount, String traceId, String traceparent, String tracestate) {
            this(eventId, topic, partitionKey, payloadJson, attemptCount,
                    traceId, traceparent, tracestate, null);
        }

        public OutboxMessage(UUID eventId, String topic, String partitionKey,
                             String payloadJson, int attemptCount) {
            this(eventId, topic, partitionKey, payloadJson, attemptCount, null, null, null, null);
        }
    }

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public AnalyticsOutboxRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void enqueue(AnalyticsEventEnvelope<?> envelope, String topic, String partitionKey,
                        String traceId, String traceparent, String tracestate) {
        final String payload;
        try {
            payload = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed serializing analytics event for outbox", e);
        }
        String sql = """
            INSERT INTO analytics_outbox (
                event_id, topic, partition_key, payload_json, trace_id, traceparent, tracestate
            )
            VALUES (
                :eventId, :topic, :partitionKey, CAST(:payload AS jsonb),
                :traceId, :traceparent, :tracestate
            )
            ON CONFLICT (event_id) DO NOTHING
        """;
        int affected = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("eventId", envelope.metadata().eventId())
                .addValue("topic", topic)
                .addValue("partitionKey", partitionKey)
                .addValue("payload", payload)
                .addValue("traceId", traceId)
                .addValue("traceparent", traceparent)
                .addValue("tracestate", tracestate));
        if (affected == 0) {
            Boolean identicalEvent = jdbcTemplate.queryForObject("""
                    SELECT EXISTS (
                        SELECT 1 FROM analytics_outbox
                        WHERE event_id = :eventId
                          AND topic = :topic
                          AND partition_key = :partitionKey
                          AND payload_json = CAST(:payload AS jsonb)
                    )
                    """, new MapSqlParameterSource()
                    .addValue("eventId", envelope.metadata().eventId())
                    .addValue("topic", topic)
                    .addValue("partitionKey", partitionKey)
                    .addValue("payload", payload), Boolean.class);
            if (Boolean.TRUE.equals(identicalEvent)) {
                return;
            }
            throw new IllegalStateException(
                    "Conflicting analytics outbox event for eventId " + envelope.metadata().eventId()
            );
        }
        if (affected != 1) {
            throw new IllegalStateException("Unexpected analytics outbox insert count: " + affected);
        }
    }

    @Transactional
    public void enqueue(AnalyticsEventEnvelope<?> envelope, String topic, String partitionKey,
                        String traceId) {
        enqueue(envelope, topic, partitionKey, traceId, null, null);
    }

    @Transactional
    public void enqueue(AnalyticsEventEnvelope<?> envelope, String topic, String partitionKey) {
        enqueue(envelope, topic, partitionKey, null);
    }

    @Transactional
    public List<OutboxMessage> claimBatch(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        String claimSql = """
            WITH candidates AS (
                SELECT event_id
                FROM analytics_outbox
                WHERE (status = 'PENDING' AND available_at <= now())
                   OR (status = 'PROCESSING' AND locked_at < now() - interval '5 minutes')
                ORDER BY created_at
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            ),
            claimed AS (
                UPDATE analytics_outbox AS outbox
                SET status = 'PROCESSING',
                    locked_at = clock_timestamp(),
                    attempt_count = outbox.attempt_count + 1
                FROM candidates
                WHERE outbox.event_id = candidates.event_id
                RETURNING outbox.event_id, outbox.topic, outbox.partition_key,
                          outbox.payload_json::text AS payload_json, outbox.attempt_count,
                          outbox.trace_id, outbox.traceparent, outbox.tracestate,
                          outbox.locked_at, outbox.created_at
            )
            SELECT event_id, topic, partition_key, payload_json, attempt_count,
                   trace_id, traceparent, tracestate, locked_at
            FROM claimed
            ORDER BY created_at
        """;
        return jdbcTemplate.query(
                claimSql,
                new MapSqlParameterSource("batchSize", batchSize),
                (rs, rowNum) -> new OutboxMessage(
                        rs.getObject("event_id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getString("payload_json"),
                        rs.getInt("attempt_count"),
                        rs.getString("trace_id"),
                        rs.getString("traceparent"),
                        rs.getString("tracestate"),
                        rs.getTimestamp("locked_at").toInstant()
                )
        );
    }

    public boolean markPublished(OutboxMessage message) {
        Instant lockedAt = requireLockTimestamp(message);
        int updated = jdbcTemplate.update("""
                UPDATE analytics_outbox
                SET status = 'PUBLISHED', published_at = now(), locked_at = NULL, last_error = NULL
                WHERE event_id = :eventId AND status = 'PROCESSING' AND locked_at = :lockedAt
                """, new MapSqlParameterSource()
                .addValue("eventId", message.eventId())
                .addValue("lockedAt", OffsetDateTime.ofInstant(lockedAt, ZoneOffset.UTC)));
        return updated == 1;
    }

    public boolean markFailed(OutboxMessage message, Throwable failure) {
        Instant lockedAt = requireLockTimestamp(message);
        long retryMillis = Math.min(300_000L, 1_000L << Math.min(message.attemptCount(), 8));
        int updated = jdbcTemplate.update("""
                UPDATE analytics_outbox
                SET status = 'PENDING', available_at = :availableAt, locked_at = NULL, last_error = :error
                WHERE event_id = :eventId AND status = 'PROCESSING' AND locked_at = :lockedAt
                """, new MapSqlParameterSource()
                .addValue("availableAt", OffsetDateTime.now(ZoneOffset.UTC).plus(retryMillis, ChronoUnit.MILLIS))
                .addValue("error", failure.toString())
                .addValue("eventId", message.eventId())
                .addValue("lockedAt", OffsetDateTime.ofInstant(lockedAt, ZoneOffset.UTC)));
        return updated == 1;
    }

    private Instant requireLockTimestamp(OutboxMessage message) {
        if (message.lockedAt() == null) {
            throw new IllegalArgumentException("Outbox message has no claim lock timestamp");
        }
        return message.lockedAt();
    }
}
