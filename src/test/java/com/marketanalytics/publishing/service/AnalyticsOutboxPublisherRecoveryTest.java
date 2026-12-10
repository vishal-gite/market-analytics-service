package com.marketanalytics.publishing.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;
import com.marketanalytics.publishing.kafka.AnalyticsKafkaPublisher;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.model.AnalyticsEventMetadata;
import com.marketanalytics.publishing.model.AnalyticsEventType;
import com.marketanalytics.publishing.persistence.AnalyticsOutboxRepository;
import com.marketanalytics.publishing.persistence.AnalyticsOutboxRepository.OutboxMessage;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AnalyticsOutboxPublisherRecoveryTest {

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final AnalyticsOutboxRepository repository = mock(AnalyticsOutboxRepository.class);
    private final AnalyticsKafkaPublisher kafka = mock(AnalyticsKafkaPublisher.class);
    private final NumericTraceIdAllocator allocator = mock(NumericTraceIdAllocator.class);

    @Test
    void crashAfterAcknowledgedSendLeavesClaimForStaleRecoveryAndDuplicateDelivery() throws Exception {
        OutboxMessage first = message(1);
        OutboxMessage reclaimed = new OutboxMessage(first.eventId(), first.topic(), first.partitionKey(),
                first.payloadJson(), 2, first.traceId(), null, null);
        when(repository.claimBatch(10)).thenReturn(List.of(first), List.of(), List.of(reclaimed), List.of());
        @SuppressWarnings("unchecked")
        SendResult<String, Object> ack = mock(SendResult.class);
        List<AnalyticsEventEnvelope<?>> deliveries = new ArrayList<>();
        when(kafka.publish(eq(first.topic()), eq(first.partitionKey()), any(), eq(first.traceId())))
                .thenAnswer(invocation -> {
                    deliveries.add(invocation.getArgument(2));
                    return CompletableFuture.completedFuture(ack);
                });
        doThrow(new SimulatedProcessDeath()).doReturn(true).when(repository).markPublished(any());

        assertThrows(SimulatedProcessDeath.class, () -> publisher().publishPendingEvents());
        verify(repository, never()).markFailed(any(), any());
        publisher().publishPendingEvents(); // still locked
        assertEquals(1, deliveries.size());
        publisher().publishPendingEvents(); // a later stale claim
        publisher().publishPendingEvents(); // published

        assertEquals(2, deliveries.size());
        assertEquals(deliveries.get(0), deliveries.get(1));
        assertEquals(first.eventId(), deliveries.get(0).metadata().eventId());
        verify(repository, times(2)).markPublished(any());
        verify(kafka, times(2)).publish(eq(first.topic()), eq(first.partitionKey()), any(), eq(first.traceId()));

        // Illustrative consumer deduplication, not a claim about a real downstream consumer.
        var idempotentConsumer = new LinkedHashMap<UUID, AnalyticsEventEnvelope<?>>();
        deliveries.forEach(event -> idempotentConsumer.putIfAbsent(event.metadata().eventId(), event));
        assertEquals(1, idempotentConsumer.size());
    }

    @Test
    void markPublishedExceptionAfterAcknowledgementIsRetriedAndCanRedeliver() throws Exception {
        OutboxMessage message = message(1);
        OutboxMessage retry = new OutboxMessage(message.eventId(), message.topic(), message.partitionKey(),
                message.payloadJson(), 2, message.traceId(), null, null);
        when(repository.claimBatch(10)).thenReturn(List.of(message), List.of(retry));
        @SuppressWarnings("unchecked")
        SendResult<String, Object> ack = mock(SendResult.class);
        when(kafka.publish(anyString(), anyString(), any(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(ack));
        doThrow(new IllegalStateException("database unavailable")).doReturn(true)
                .when(repository).markPublished(any());

        publisher().publishPendingEvents();
        verify(repository).markFailed(eq(message), any(IllegalStateException.class));
        publisher().publishPendingEvents();
        verify(kafka, times(2)).publish(eq(message.topic()), eq(message.partitionKey()), any(), eq(message.traceId()));
        verify(repository, times(2)).markPublished(any());
    }

    @Test
    void failedSendIsNotMarkedPublishedEvenWhenRecordingFailureAlsoFails() throws Exception {
        OutboxMessage message = message(1);
        when(repository.claimBatch(10)).thenReturn(List.of(message));
        when(kafka.publish(anyString(), anyString(), any(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
        doThrow(new IllegalStateException("database unavailable"))
                .when(repository).markFailed(eq(message), any());

        assertThrows(IllegalStateException.class, () -> publisher().publishPendingEvents());
        verify(repository, never()).markPublished(any());
        verify(repository).markFailed(eq(message), any());
    }

    private AnalyticsOutboxPublisher publisher() {
        return new AnalyticsOutboxPublisher(repository, kafka, mapper, 10, allocator);
    }

    private OutboxMessage message(int attempt) throws Exception {
        UUID id = UUID.fromString("12345678-1234-1234-1234-123456789012");
        var metadata = new AnalyticsEventMetadata(id, AnalyticsEventType.INSTRUMENT_PRICING_UPDATED, 1,
                UUID.fromString("22345678-1234-1234-1234-123456789012"), 42L, "NIFTY",
                Instant.parse("2026-11-14T09:30:00Z"), Instant.parse("2026-11-14T09:30:01Z"),
                List.of(), "master-v1", "model-v1", null, "test");
        AnalyticsEventEnvelope<JsonNode> envelope = new AnalyticsEventEnvelope<>(metadata, mapper.readTree("{\"price\":42}"));
        return new OutboxMessage(id, "analytics.topic", "NIFTY", mapper.writeValueAsString(envelope),
                attempt, "1234567890", null, null);
    }

    private static class SimulatedProcessDeath extends Error {
    }
}
