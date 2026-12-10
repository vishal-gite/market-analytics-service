package com.qfae.publishing.service;

import com.qfae.publishing.kafka.AnalyticsTopicResolver;
import com.qfae.publishing.model.AnalyticsEventEnvelope;
import com.qfae.publishing.model.AnalyticsEventMetadata;
import com.qfae.publishing.model.AnalyticsEventType;
import com.qfae.publishing.persistence.AnalyticsOutboxRepository;
import com.qfae.publishing.persistence.AnalyticsPersistenceService;
import com.qfae.publishing.redis.RedisAnalyticsSnapshotStore;
import com.qfae.observability.tracing.NumericTraceIdAllocator;
import com.qfae.pricing.model.PricingResult;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;

class AnalyticsPublicationServiceTest {

    @Test
    void cachesTheQualityBearingEventEnvelopeAfterPersistingPricing() {
        AnalyticsPersistenceService persistence = mock(AnalyticsPersistenceService.class);
        AnalyticsOutboxRepository outbox = mock(AnalyticsOutboxRepository.class);
        AnalyticsTopicResolver topicResolver = mock(AnalyticsTopicResolver.class);
        RedisAnalyticsSnapshotStore redis = mock(RedisAnalyticsSnapshotStore.class);
        AnalyticsPublicationService service =
                new AnalyticsPublicationService(persistence, outbox, topicResolver, redis,
                        mock(NumericTraceIdAllocator.class));
        PricingResult pricing = mock(PricingResult.class);
        when(pricing.instrumentToken()).thenReturn(42L);
        UUID eventId = UUID.randomUUID();
        AnalyticsEventEnvelope<String> envelope = new AnalyticsEventEnvelope<>(
                new AnalyticsEventMetadata(
                        eventId,
                        AnalyticsEventType.INSTRUMENT_PRICING_UPDATED,
                        1,
                        UUID.randomUUID(),
                        42L,
                        "NIFTY",
                        Instant.parse("2026-11-10T09:30:00Z"),
                        Instant.parse("2026-11-10T09:30:01Z"),
                        List.of(),
                        "master-v1",
                        "model-v1",
                        null,
                        "test"
                ),
                "quality-and-identity-bearing-payload"
        );

        service.publishPricing(pricing, null, null, null, null, envelope);

        verify(redis).saveSnapshot("pricing:42", envelope);
    }

    @Test
    void persistsW3cParentContextWithTheDurableOutboxRecord() {
        AnalyticsPersistenceService persistence = mock(AnalyticsPersistenceService.class);
        AnalyticsOutboxRepository outbox = mock(AnalyticsOutboxRepository.class);
        AnalyticsTopicResolver topicResolver = mock(AnalyticsTopicResolver.class);
        RedisAnalyticsSnapshotStore redis = mock(RedisAnalyticsSnapshotStore.class);
        AnalyticsPublicationService service =
                new AnalyticsPublicationService(persistence, outbox, topicResolver, redis,
                        mock(NumericTraceIdAllocator.class));
        PricingResult pricing = mock(PricingResult.class);
        when(pricing.instrumentToken()).thenReturn(42L);
        AnalyticsEventEnvelope<String> envelope = new AnalyticsEventEnvelope<>(
                new AnalyticsEventMetadata(
                        UUID.randomUUID(),
                        AnalyticsEventType.INSTRUMENT_PRICING_UPDATED,
                        1,
                        UUID.randomUUID(),
                        42L,
                        "NIFTY",
                        Instant.parse("2026-11-10T09:30:00Z"),
                        Instant.parse("2026-11-10T09:30:01Z"),
                        List.of(),
                        "master-v1",
                        "model-v1",
                        null,
                        "test"
                ),
                "quality-and-identity-bearing-payload"
        );
        MDC.put("traceId", "1234567890");
        MDC.put("traceparent", "00-000000000000000000000000499602d2-0123456789abcdef-01");
        MDC.put("tracestate", "vendor=value");
        try {
            service.publishPricing(pricing, null, null, null, null, envelope);
        } finally {
            MDC.clear();
        }

        verify(outbox).enqueue(
                eq(envelope),
                isNull(),
                eq("NIFTY"),
                eq("1234567890"),
                eq("00-000000000000000000000000499602d2-0123456789abcdef-01"),
                eq("vendor=value")
        );
    }
}
