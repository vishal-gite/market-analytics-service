package com.marketanalytics.publishing.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.publishing.kafka.AnalyticsKafkaPublisher;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.persistence.AnalyticsOutboxRepository;
import com.marketanalytics.publishing.persistence.AnalyticsOutboxRepository.OutboxMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.MDC;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;

@Component
public class AnalyticsOutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsOutboxPublisher.class);
    private static final TypeReference<AnalyticsEventEnvelope<JsonNode>> ENVELOPE_TYPE = new TypeReference<>() {};

    private final AnalyticsOutboxRepository outboxRepository;
    private final AnalyticsKafkaPublisher kafkaPublisher;
    private final ObjectMapper objectMapper;
    private final int batchSize;
    private final NumericTraceIdAllocator traceIdAllocator;

    public AnalyticsOutboxPublisher(
            AnalyticsOutboxRepository outboxRepository,
            AnalyticsKafkaPublisher kafkaPublisher,
            ObjectMapper objectMapper,
            @Value("${analytics.publishing.outbox.batch-size:50}") int batchSize,
            NumericTraceIdAllocator traceIdAllocator
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaPublisher = kafkaPublisher;
        this.objectMapper = objectMapper;
        this.batchSize = Math.max(1, batchSize);
        this.traceIdAllocator = traceIdAllocator;
    }

    @Scheduled(fixedDelayString = "${analytics.publishing.outbox.poll-interval-ms:1000}")
    public void publishPendingEvents() {
        List<OutboxMessage> batch = outboxRepository.claimBatch(batchSize);
        for (OutboxMessage message : batch) {
            publish(message);
        }
    }

    private void publish(OutboxMessage message) {
        try {
            AnalyticsEventEnvelope<JsonNode> envelope = objectMapper.readValue(message.payloadJson(), ENVELOPE_TYPE);
            String traceId = NumericTraceIdAllocator.isValid(message.traceId())
                    ? message.traceId() : traceIdAllocator.nextId();
            MDC.put("traceId", traceId);
            if (message.traceparent() != null) {
                MDC.put("traceparent", message.traceparent());
            } else {
                MDC.remove("traceparent");
            }
            if (message.tracestate() != null) {
                MDC.put("tracestate", message.tracestate());
            } else {
                MDC.remove("tracestate");
            }
            SendResult<String, Object> sendResult = kafkaPublisher.publish(
                    message.topic(),
                    message.partitionKey(),
                    envelope,
                    traceId
            ).get(30, TimeUnit.SECONDS);
            if (sendResult == null) {
                throw new IllegalStateException("Kafka publisher returned no send result");
            }
            if (!outboxRepository.markPublished(message)) {
                log.warn("Outbox publication claim expired before acknowledgement update for event {}",
                        message.eventId());
            }
        } catch (Exception e) {
            log.error("Failed publishing analytics outbox event {} to {}; it will be retried",
                    message.eventId(), message.topic(), e);
            if (!outboxRepository.markFailed(message, e)) {
                log.warn("Outbox retry claim expired before failure update for event {}",
                        message.eventId());
            }
        } finally {
            MDC.remove("traceId");
            MDC.remove("spanId");
            MDC.remove("traceparent");
            MDC.remove("tracestate");
        }
    }
}
