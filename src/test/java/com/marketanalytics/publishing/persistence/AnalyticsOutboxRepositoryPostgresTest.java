package com.marketanalytics.publishing.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;
import com.marketanalytics.publishing.kafka.AnalyticsKafkaPublisher;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.model.AnalyticsEventMetadata;
import com.marketanalytics.publishing.model.AnalyticsEventType;
import com.marketanalytics.publishing.service.AnalyticsOutboxPublisher;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@EnabledIfSystemProperty(named = "isolated.outbox.repository.test", matches = "true")
class AnalyticsOutboxRepositoryPostgresTest {

    private SingleConnectionDataSource dataSource;
    private JdbcTemplate jdbc;
    private AnalyticsOutboxRepository repository;
    private TransactionTemplate transactions;

    @BeforeEach
    void setUp() throws Exception {
        String url = required("isolated.outbox.repository.jdbc-url");
        if (!url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/analytics_trigger_test")
                || !"true".equals(System.getProperty("isolated.outbox.repository.confirm-disposable"))) {
            throw new IllegalStateException("Requires an independently confirmed disposable loopback analytics_trigger_test DB");
        }
        dataSource = new SingleConnectionDataSource(url, required("isolated.outbox.repository.username"),
                required("isolated.outbox.repository.password"), true);
        jdbc = new JdbcTemplate(dataSource);
        assertEquals("analytics_trigger_test", jdbc.queryForObject("SELECT current_database()", String.class));
        assertEquals("127.0.0.1", jdbc.queryForObject("SELECT host(inet_server_addr())", String.class));
        jdbc.execute("SET search_path TO pg_temp, pg_catalog");

        // All DDL is session-local: no Flyway migration or persistent table is created.
        String v2 = Files.readString(Path.of("src", "main", "resources", "db", "migration",
                "V2__analytics_outbox.sql"));
        jdbc.execute(v2.replace("CREATE TABLE IF NOT EXISTS analytics_outbox",
                "CREATE TEMPORARY TABLE analytics_outbox"));
        for (String file : List.of("V5__numeric_trace_propagation.sql", "V6__durable_w3c_trace_context.sql")) {
            String migration = Files.readString(Path.of("src", "main", "resources", "db", "migration", file));
            jdbc.execute(migration.substring(migration.indexOf("ALTER TABLE analytics_outbox")));
        }
        repository = new AnalyticsOutboxRepository(new NamedParameterJdbcTemplate(dataSource),
                new ObjectMapper().findAndRegisterModules());
        transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) {
            dataSource.destroy();
        }
    }

    @Test
    void duplicateEnqueueIsIdempotentButConflictingIdentityIsRejected() {
        var event = envelope("original");
        enqueue(event, "analytics.topic", "NIFTY", "1234567890");
        enqueue(event, "analytics.topic", "NIFTY", "9999999999");
        assertEquals(1, count());
        assertEquals("1234567890", jdbc.queryForObject("SELECT trace_id FROM analytics_outbox", String.class));
        assertThrows(IllegalStateException.class, () -> enqueue(envelope("changed"), "analytics.topic", "NIFTY", null));
        assertThrows(IllegalStateException.class, () -> enqueue(event, "other.topic", "NIFTY", null));
        assertThrows(IllegalStateException.class, () -> enqueue(event, "analytics.topic", "OTHER", null));
        assertEquals(1, count());
    }

    @Test
    void committedClaimSurvivesCrashUntilStaleThenIsRedeliveredAndPublished() {
        var event = envelope("original");
        enqueue(event, "analytics.topic", "NIFTY", "1234567890");
        var first = claim().getFirst();
        assertEquals(1, first.attemptCount());
        assertEquals("PROCESSING", status());
        assertTrue(claim().isEmpty());

        // Model an acknowledged Kafka send followed by process death before markPublished.
        jdbc.update("UPDATE analytics_outbox SET locked_at = now() - interval '6 minutes'");
        var second = claim().getFirst();
        assertEquals(2, second.attemptCount());
        assertTrue(second.lockedAt().isAfter(first.lockedAt()));
        assertEquals(first.eventId(), second.eventId());
        assertEquals(first.payloadJson(), second.payloadJson());
        assertEquals(first.topic(), second.topic());
        assertEquals(first.partitionKey(), second.partitionKey());
        assertEquals(first.traceId(), second.traceId());
        assertFalse(repository.markFailed(first, new IllegalStateException("stale publisher failure")));
        assertEquals("PROCESSING", status());
        assertTrue(repository.markPublished(second));
        assertEquals("PUBLISHED", status());
        assertFalse(repository.markFailed(second, new IllegalStateException("late failure")));
        assertEquals("PUBLISHED", status());
        assertTrue(claim().isEmpty());
        assertEquals(2, jdbc.queryForObject("SELECT attempt_count FROM analytics_outbox", Integer.class));
    }

    @Test
    void postgresClaimRecoversAfterAcknowledgedKafkaSendAndDatabaseAckCrash() throws Exception {
        enqueue(envelope("original"), "analytics.topic", "NIFTY", "1234567890");
        AnalyticsOutboxRepository failingAcknowledgement = spy(repository);
        doThrow(new SimulatedProcessDeath()).when(failingAcknowledgement).markPublished(any());
        AnalyticsKafkaPublisher kafka = mock(AnalyticsKafkaPublisher.class);
        @SuppressWarnings("unchecked")
        SendResult<String, Object> ack = mock(SendResult.class);
        when(kafka.publish(anyString(), anyString(), any(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(ack));

        AnalyticsOutboxPublisher firstPublisher = new AnalyticsOutboxPublisher(
                failingAcknowledgement, kafka, new ObjectMapper().findAndRegisterModules(), 10,
                mock(NumericTraceIdAllocator.class)
        );
        assertThrows(SimulatedProcessDeath.class, firstPublisher::publishPendingEvents);
        assertEquals("PROCESSING", status());
        verify(kafka, times(1)).publish(eq("analytics.topic"), eq("NIFTY"), any(), eq("1234567890"));

        jdbc.update("UPDATE analytics_outbox SET locked_at = now() - interval '6 minutes'");
        AnalyticsOutboxPublisher recoveredPublisher = new AnalyticsOutboxPublisher(
                repository, kafka, new ObjectMapper().findAndRegisterModules(), 10,
                mock(NumericTraceIdAllocator.class)
        );
        recoveredPublisher.publishPendingEvents();

        assertEquals("PUBLISHED", status());
        assertEquals(2, jdbc.queryForObject("SELECT attempt_count FROM analytics_outbox", Integer.class));
        verify(kafka, times(2)).publish(eq("analytics.topic"), eq("NIFTY"), any(), eq("1234567890"));
    }

    @Test
    void rolledBackClaimRemainsAvailableWithoutIncrementingAttempts() {
        enqueue(envelope("original"), "analytics.topic", "NIFTY", null);
        transactions.executeWithoutResult(status -> {
            assertEquals(1, repository.claimBatch(10).getFirst().attemptCount());
            status.setRollbackOnly();
        });
        assertEquals("PENDING", status());
        assertEquals(0, jdbc.queryForObject("SELECT attempt_count FROM analytics_outbox", Integer.class));
        assertEquals(1, claim().getFirst().attemptCount());
    }

    @Test
    void failedClaimIsDelayedAndThenCanBeRetried() {
        enqueue(envelope("original"), "analytics.topic", "NIFTY", null);
        var first = claim().getFirst();
        repository.markFailed(first, new IllegalStateException("send failed"));
        assertEquals("PENDING", status());
        assertTrue(claim().isEmpty());
        jdbc.update("UPDATE analytics_outbox SET available_at = now() - interval '1 second'");
        assertEquals(2, claim().getFirst().attemptCount());
    }

    private List<AnalyticsOutboxRepository.OutboxMessage> claim() {
        return transactions.execute(status -> repository.claimBatch(10));
    }

    private void enqueue(AnalyticsEventEnvelope<String> event, String topic, String key, String traceId) {
        transactions.executeWithoutResult(status -> repository.enqueue(event, topic, key, traceId));
    }

    private int count() {
        return jdbc.queryForObject("SELECT count(*) FROM analytics_outbox", Integer.class);
    }

    private String status() {
        return jdbc.queryForObject("SELECT status FROM analytics_outbox", String.class);
    }

    private AnalyticsEventEnvelope<String> envelope(String payload) {
        return new AnalyticsEventEnvelope<>(new AnalyticsEventMetadata(
                UUID.fromString("12345678-1234-1234-1234-123456789012"),
                AnalyticsEventType.INSTRUMENT_PRICING_UPDATED, 1,
                UUID.fromString("22345678-1234-1234-1234-123456789012"), 42L, "NIFTY",
                Instant.parse("2026-11-14T09:30:00Z"), Instant.parse("2026-11-14T09:30:01Z"),
                List.of(), "master-v1", "model-v1", null, "test"), payload);
    }

    private String required(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing isolated outbox test property: " + name);
        }
        return value;
    }

    private static class SimulatedProcessDeath extends Error {
    }
}
