package com.qfae.publishing.service;

import com.qfae.greeks.model.GreeksCalculationResult;
import com.qfae.instrument.model.InstrumentIdentity;
import com.qfae.publishing.kafka.AnalyticsTopicResolver;
import com.qfae.publishing.model.AnalyticsEventEnvelope;
import com.qfae.publishing.persistence.AnalyticsOutboxRepository;
import com.qfae.publishing.persistence.AnalyticsPersistenceService;
import com.qfae.publishing.redis.RedisAnalyticsSnapshotStore;
import com.qfae.pricing.model.PricingInput;
import com.qfae.pricing.model.PricingResult;
import com.qfae.quality.model.MetricQualityResult;
import com.qfae.synchronization.model.SynchronizedMarketSnapshot;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.slf4j.MDC;
import com.qfae.observability.tracing.TraceHeaderSupport;
import com.qfae.observability.tracing.NumericTraceIdAllocator;

@Service
public class AnalyticsPublicationService {

    private final AnalyticsPersistenceService persistenceService;
    private final AnalyticsOutboxRepository outboxRepository;
    private final AnalyticsTopicResolver topicResolver;
    private final RedisAnalyticsSnapshotStore redisStore;
    private final NumericTraceIdAllocator traceIdAllocator;

    public AnalyticsPublicationService(
            AnalyticsPersistenceService persistenceService,
            AnalyticsOutboxRepository outboxRepository,
            AnalyticsTopicResolver topicResolver,
            RedisAnalyticsSnapshotStore redisStore,
            NumericTraceIdAllocator traceIdAllocator
    ) {
        this.persistenceService = persistenceService;
        this.outboxRepository = outboxRepository;
        this.topicResolver = topicResolver;
        this.redisStore = redisStore;
        this.traceIdAllocator = traceIdAllocator;
    }

    @Transactional
    public void publishAndPersist(
            String redisKey,
            Object dbEntity,
            AnalyticsEventEnvelope<?> kafkaEnvelope
    ) {
        if (dbEntity != null) {
            persistenceService.persist(dbEntity);
        }

        if (redisKey != null && dbEntity != null) {
            redisStore.saveSnapshot(redisKey, dbEntity);
        }

        if (kafkaEnvelope != null) {
            String key = kafkaEnvelope.metadata().underlyingSymbol() != null
                    ? kafkaEnvelope.metadata().underlyingSymbol()
                    : String.valueOf(kafkaEnvelope.metadata().instrumentToken());
            outboxRepository.enqueue(
                    kafkaEnvelope,
                    topicResolver.resolveTopic(kafkaEnvelope.metadata().eventType()),
                    key,
                    resolvedTraceId(),
                    MDC.get("traceparent"),
                    MDC.get("tracestate")
            );
        }
    }

    @Transactional
    public void publishPricing(
            PricingResult result,
            PricingInput input,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source,
            AnalyticsEventEnvelope<?> envelope
    ) {
        persistenceService.persistPricing(result, input, identity, quality, source);
            redisStore.saveSnapshot("pricing:" + result.instrumentToken(), envelope);
        enqueue(envelope);
    }

    @Transactional
    public void publishGreeks(
            GreeksCalculationResult result,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source,
            AnalyticsEventEnvelope<?> envelope
    ) {
        persistenceService.persistGreeks(result, identity, quality, source);
        redisStore.saveSnapshot("greeks:" + result.instrumentToken(), envelope);
        enqueue(envelope);
    }

    private void enqueue(AnalyticsEventEnvelope<?> envelope) {
        String key = envelope.metadata().underlyingSymbol() != null
                ? envelope.metadata().underlyingSymbol()
                : String.valueOf(envelope.metadata().instrumentToken());
        outboxRepository.enqueue(
                envelope,
                topicResolver.resolveTopic(envelope.metadata().eventType()),
                key,
                resolvedTraceId(),
                MDC.get("traceparent"),
                MDC.get("tracestate")
        );
    }

    private String resolvedTraceId() {
        String current = MDC.get("traceId");
        return TraceHeaderSupport.validTraceId(current) ? current : traceIdAllocator.nextId();
    }
}