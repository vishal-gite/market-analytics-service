package com.marketanalytics.ingestion.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.marketanalytics.ingestion.config.KafkaTopicSubscriptionConfig;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Handles malformed, schema-incompatible, or domain-invalid incoming Kafka messages
 * by publishing a structured quarantine record to the DLQ topic.
 */
@Component
public class InvalidMarketEventHandler {

    private static final Logger log = LoggerFactory.getLogger(InvalidMarketEventHandler.class);

    private final KafkaTemplate<String, String> dlqKafkaTemplate;
    private final KafkaTopicSubscriptionConfig topicConfig;
    private final ObjectMapper objectMapper;
    private final AtomicLong quarantinedCount = new AtomicLong(0);

    public InvalidMarketEventHandler(
            @Qualifier("ingestionDlqKafkaTemplate") KafkaTemplate<String, String> dlqKafkaTemplate,
            KafkaTopicSubscriptionConfig topicConfig,
            ObjectMapper objectMapper
    ) {
        this.dlqKafkaTemplate = dlqKafkaTemplate;
        this.topicConfig = topicConfig;
        this.objectMapper = objectMapper;
    }

    public EventProcessingResult handleInvalidEvent(
            UUID eventId,
            long instrumentToken,
            String sourceTopic,
            int sourcePartition,
            long sourceOffset,
            String partitionKey,
            String rawPayload,
            String failureReason
    ) {
        long count = quarantinedCount.incrementAndGet();
        log.warn("Quarantining invalid market event #{} [topic={}, partition={}, offset={}, token={}, eventId={}]: {}",
                count, sourceTopic, sourcePartition, sourceOffset, instrumentToken, eventId, failureReason);

        Map<String, Object> dlqEnvelope = new LinkedHashMap<>();
        dlqEnvelope.put("quarantineId", UUID.randomUUID().toString());
        dlqEnvelope.put("originalEventId", eventId != null ? eventId.toString() : null);
        dlqEnvelope.put("instrumentToken", instrumentToken);
        dlqEnvelope.put("sourceTopic", sourceTopic);
        dlqEnvelope.put("sourcePartition", sourcePartition);
        dlqEnvelope.put("sourceOffset", sourceOffset);
        dlqEnvelope.put("failureReason", failureReason);
        dlqEnvelope.put("quarantinedAt", Instant.now().toString());
        dlqEnvelope.put("rawMessage", rawPayload);

        final String dlqJson;
        try {
            dlqJson = objectMapper.writeValueAsString(dlqEnvelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed serializing invalid market event for the DLQ", e);
        }
        String key = partitionKey != null ? partitionKey : String.valueOf(instrumentToken);
        try {
            dlqKafkaTemplate.send(topicConfig.getInvalidEventsDlqTopic(), key, dlqJson)
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing invalid market event to the DLQ", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException(
                    "Failed publishing invalid market event to DLQ topic " + topicConfig.getInvalidEventsDlqTopic(),
                    e
            );
        }

        return EventProcessingResult.quarantinedToDlq(
                eventId,
                instrumentToken,
                sourceTopic,
                sourcePartition,
                sourceOffset,
                failureReason
        );
    }

    public long getQuarantinedCount() {
        return quarantinedCount.get();
    }
}