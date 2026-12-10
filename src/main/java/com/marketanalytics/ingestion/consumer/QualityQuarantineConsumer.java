package com.marketanalytics.ingestion.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.ingestion.config.KafkaTopicSubscriptionConfig;
import com.marketanalytics.ingestion.handler.InvalidMarketEventHandler;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

@Component
public class QualityQuarantineConsumer {

    private final ObjectMapper objectMapper;
    private final KafkaTopicSubscriptionConfig topicConfig;
    private final InvalidMarketEventHandler invalidEventHandler;

    public QualityQuarantineConsumer(
            ObjectMapper objectMapper,
            KafkaTopicSubscriptionConfig topicConfig,
            InvalidMarketEventHandler invalidEventHandler
    ) {
        this.objectMapper = objectMapper;
        this.topicConfig = topicConfig;
        this.invalidEventHandler = invalidEventHandler;
    }

    @KafkaListener(
            topics = "${analytics.ingestion.kafka.quality-events-topic:marketdata.quality.dlq}",
            groupId = "${analytics.ingestion.kafka.consumer-group-id:market-analytics-service-v1}",
            containerFactory = "systemKafkaListenerContainerFactory"
    )
    public void onQualityQuarantineMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        JsonNode payload;
        try {
            payload = objectMapper.readTree(record.value());
        } catch (JsonProcessingException e) {
            quarantine(record, 0L, "Invalid Service 1 quality event JSON: " + e.getMessage());
            acknowledgment.acknowledge();
            return;
        }

        String quarantineId = text(payload, "quarantineId");
        long instrumentToken = payload != null && payload.has("instrumentToken")
                ? payload.path("instrumentToken").asLong()
                : 0L;
        String quarantinedAt = text(payload, "quarantinedAt");
        try {
            if (payload == null || !payload.isObject()
                    || quarantineId == null || instrumentToken <= 0L
                    || quarantinedAt == null) {
                quarantine(record, instrumentToken,
                        "Service 1 quality event is missing quarantineId, positive instrumentToken, or quarantinedAt");
                acknowledgment.acknowledge();
                return;
            }
            UUID.fromString(quarantineId);
            Instant.parse(quarantinedAt);
        } catch (RuntimeException e) {
            quarantine(record, instrumentToken,
                    "Service 1 quality event has invalid quarantineId or quarantinedAt: " + e.getMessage());
            acknowledgment.acknowledge();
            return;
        }

        acknowledgment.acknowledge();
    }

    private void quarantine(ConsumerRecord<String, String> record, long instrumentToken, String reason) {
        invalidEventHandler.handleInvalidEvent(
                null,
                instrumentToken,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                reason
        );
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}
