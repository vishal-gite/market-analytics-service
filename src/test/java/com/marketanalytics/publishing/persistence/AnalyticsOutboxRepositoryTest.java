package com.marketanalytics.publishing.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.model.AnalyticsEventMetadata;
import com.marketanalytics.publishing.model.AnalyticsEventType;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AnalyticsOutboxRepositoryTest {

    @Test
    void insertsNewEvent() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        when(jdbc.update(anyString(), any(SqlParameterSource.class))).thenReturn(1);
        AnalyticsOutboxRepository repository = new AnalyticsOutboxRepository(jdbc, objectMapper());

        repository.enqueue(envelope("new-payload"), "analytics.topic", "NIFTY",
                "1234567890", null, null);
    }

    @Test
    void acceptsAnIdenticalEventIdempotently() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        when(jdbc.update(anyString(), any(SqlParameterSource.class))).thenReturn(0);
        when(jdbc.queryForObject(anyString(), any(SqlParameterSource.class), eq(Boolean.class))).thenReturn(true);
        AnalyticsOutboxRepository repository = new AnalyticsOutboxRepository(jdbc, objectMapper());

        repository.enqueue(envelope("same-payload"), "analytics.topic", "NIFTY",
                "1234567890", null, null);

        verify(jdbc).update(
                org.mockito.ArgumentMatchers.contains("ON CONFLICT (event_id) DO NOTHING"),
                any(SqlParameterSource.class)
        );
    }

    @Test
    void rejectsConflictingPayloadForAnExistingEventId() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        when(jdbc.update(anyString(), any(SqlParameterSource.class))).thenReturn(0);
        when(jdbc.queryForObject(anyString(), any(SqlParameterSource.class), eq(Boolean.class))).thenReturn(false);
        AnalyticsOutboxRepository repository = new AnalyticsOutboxRepository(jdbc, objectMapper());

        assertThrows(IllegalStateException.class, () -> repository.enqueue(
                envelope("different-payload"), "analytics.topic", "NIFTY",
                "1234567890", null, null
        ));
    }

    @Test
    void claimCompletionRequiresTheLockTimestampAndReportsStaleClaims() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        when(jdbc.update(anyString(), any(SqlParameterSource.class))).thenReturn(0);
        AnalyticsOutboxRepository repository = new AnalyticsOutboxRepository(jdbc, objectMapper());
        var claim = new AnalyticsOutboxRepository.OutboxMessage(
                UUID.fromString("12345678-1234-1234-1234-123456789012"),
                "analytics.topic",
                "NIFTY",
                "{}",
                2,
                "1234567890",
                null,
                null,
                Instant.parse("2026-11-14T09:30:00Z")
        );

        org.junit.jupiter.api.Assertions.assertFalse(repository.markPublished(claim));
        org.junit.jupiter.api.Assertions.assertFalse(
                repository.markFailed(claim, new IllegalStateException("stale publisher"))
        );

        verify(jdbc, org.mockito.Mockito.times(2)).update(
                org.mockito.ArgumentMatchers.contains("AND locked_at = :lockedAt"),
                any(SqlParameterSource.class)
        );
    }

    private AnalyticsEventEnvelope<String> envelope(String payload) {
        return new AnalyticsEventEnvelope<>(
                new AnalyticsEventMetadata(
                        UUID.fromString("12345678-1234-1234-1234-123456789012"),
                        AnalyticsEventType.INSTRUMENT_PRICING_UPDATED,
                        1,
                        UUID.fromString("22345678-1234-1234-1234-123456789012"),
                        42L,
                        "NIFTY",
                        Instant.parse("2026-11-14T09:30:00Z"),
                        Instant.parse("2026-11-14T09:30:01Z"),
                        List.of(),
                        "master-v1",
                        "model-v1",
                        null,
                        "test"
                ),
                payload
        );
    }

    private ObjectMapper objectMapper() {
        return new ObjectMapper().findAndRegisterModules();
    }
}
