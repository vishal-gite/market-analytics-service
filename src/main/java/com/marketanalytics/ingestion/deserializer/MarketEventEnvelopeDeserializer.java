package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.ingestion.config.KafkaTopicSubscriptionConfig;
import com.marketanalytics.ingestion.deserializer.CandleBarDeserializer.CandleDeserializationOutcome;
import com.marketanalytics.ingestion.deserializer.CandleCorrectionDeserializer.CandleCorrectionDeserializationOutcome;
import com.marketanalytics.ingestion.deserializer.NormalizedTickDeserializer.TickDeserializationOutcome;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.EnvelopeMetadata;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.SystemStatePayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamEventType;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * Deserializes and validates Service 1's MarketEventEnvelope JSON wrapper (Steps 2-7 of Section 3).
 * Validates EventType, SchemaVersion, EventId, InstrumentToken, and delegates payload validation.
 */
@Component
public class MarketEventEnvelopeDeserializer {

    private static final int MIN_SUPPORTED_SCHEMA_VERSION = 1;
    private static final int MAX_SUPPORTED_SCHEMA_VERSION = 2;

    public record EnvelopeDeserializationResult(
            boolean valid,
            IncomingMarketEvent event,
            UUID extractedEventId,
            long extractedInstrumentToken,
            String validationFailureReason
    ) {
        public static EnvelopeDeserializationResult ok(IncomingMarketEvent event) {
            return new EnvelopeDeserializationResult(
                    true,
                    event,
                    event.eventId(),
                    event.instrumentToken(),
                    null
            );
        }

        public static EnvelopeDeserializationResult invalid(
                UUID eventId,
                long token,
                String reason
        ) {
            return new EnvelopeDeserializationResult(false, null, eventId, token, reason);
        }
    }

    private final ObjectMapper objectMapper;
    private final NormalizedTickDeserializer tickDeserializer;
    private final CandleBarDeserializer candleDeserializer;
    private final CandleCorrectionDeserializer candleCorrectionDeserializer;
    private final KafkaTopicSubscriptionConfig topicConfig;

    public MarketEventEnvelopeDeserializer(
            ObjectMapper objectMapper,
            NormalizedTickDeserializer tickDeserializer,
            CandleBarDeserializer candleDeserializer,
            CandleCorrectionDeserializer candleCorrectionDeserializer,
            KafkaTopicSubscriptionConfig topicConfig
    ) {
        this.objectMapper = objectMapper;
        this.tickDeserializer = tickDeserializer;
        this.candleDeserializer = candleDeserializer;
        this.candleCorrectionDeserializer = candleCorrectionDeserializer;
        this.topicConfig = topicConfig;
    }

    public EnvelopeDeserializationResult deserializeEnvelope(
            String rawJson,
            String sourceTopic,
            int sourcePartition,
            long sourceOffset,
            String partitionKey,
            String expectedCandleTimeframeCode
    ) {
        if (rawJson == null || rawJson.isBlank()) {
            return EnvelopeDeserializationResult.invalid(null, 0L, "Kafka message value is null or blank");
        }

        Instant consumerReceivedAt = Instant.now();

        try {
            JsonNode root = objectMapper.readTree(rawJson);
            if (root == null || !root.isObject()) {
                return EnvelopeDeserializationResult.invalid(null, 0L, "Root JSON is not an object");
            }

            JsonNode metaNode = root.get("metadata");
            JsonNode payloadNode = root.get("payload");

            if (metaNode == null || metaNode.isNull() || !metaNode.isObject()) {
                return EnvelopeDeserializationResult.invalid(null, 0L, "Missing 'metadata' object in MarketEventEnvelope");
            }
            if (payloadNode == null || payloadNode.isNull()) {
                return EnvelopeDeserializationResult.invalid(null, 0L, "Missing 'payload' in MarketEventEnvelope");
            }

            // Step 5: Event ID validate
            String rawEventId = NormalizedTickDeserializer.extractNullableText(metaNode, "eventId");
            if (rawEventId == null) {
                return EnvelopeDeserializationResult.invalid(null, 0L, "Missing metadata.eventId");
            }
            UUID eventId;
            try {
                eventId = UUID.fromString(rawEventId);
            } catch (IllegalArgumentException iae) {
                return EnvelopeDeserializationResult.invalid(null, 0L, "Malformed UUID in metadata.eventId: " + rawEventId);
            }

            // Step 6: Instrument token extract & validate
            long metaToken = NormalizedTickDeserializer.extractLongOrDefault(metaNode, "instrumentToken", 0L);

            // Step 3: Event type validate
            String rawEventType = NormalizedTickDeserializer.extractNullableText(metaNode, "eventType");
            UpstreamEventType eventType = UpstreamEventType.fromString(rawEventType);
            if (eventType == UpstreamEventType.UNKNOWN) {
                return EnvelopeDeserializationResult.invalid(eventId, metaToken, "Unrecognized metadata.eventType: " + rawEventType);
            }

            Set<UpstreamEventType> allowedForTopic = topicConfig.getAllowedEventTypesForTopic(sourceTopic);
            if (!allowedForTopic.isEmpty() && !allowedForTopic.contains(eventType)) {
                return EnvelopeDeserializationResult.invalid(
                        eventId,
                        metaToken,
                        "Event type " + eventType + " is not permitted on topic " + sourceTopic
                );
            }

            // Step 4: Schema version validate
            int schemaVersion = (int) NormalizedTickDeserializer.extractLongOrDefault(metaNode, "schemaVersion", 0L);
            if (schemaVersion < MIN_SUPPORTED_SCHEMA_VERSION || schemaVersion > MAX_SUPPORTED_SCHEMA_VERSION) {
                return EnvelopeDeserializationResult.invalid(
                        eventId,
                        metaToken,
                        "Unsupported metadata.schemaVersion: " + schemaVersion
                );
            }

            String traceId = NormalizedTickDeserializer.extractNullableText(metaNode, "traceId");
            String publisherId = NormalizedTickDeserializer.extractNullableText(metaNode, "publisherId");
            Instant publishedAt = NormalizedTickDeserializer.extractNullableInstant(metaNode, "timestamp");
            if (publishedAt == null) {
                publishedAt = consumerReceivedAt;
            }

            EnvelopeMetadata metadata = new EnvelopeMetadata(
                    eventId,
                    eventType,
                    rawEventType,
                    schemaVersion,
                    metaToken,
                    traceId,
                    publisherId,
                    publishedAt
            );

            // Step 7: Payload validate & deserialize by domain
            if (eventType == UpstreamEventType.TICK_NORMALIZED) {
                if (metaToken <= 0L) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, "TICK_NORMALIZED requires instrumentToken > 0");
                }
                TickDeserializationOutcome tickOutcome = tickDeserializer.deserialize(payloadNode, metaToken);
                if (!tickOutcome.valid()) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, tickOutcome.errorMessage());
                }
                return EnvelopeDeserializationResult.ok(new IncomingMarketEvent(
                        metadata,
                        sourceTopic,
                        sourcePartition,
                        sourceOffset,
                        partitionKey,
                        consumerReceivedAt,
                        payloadNode,
                        tickOutcome.payload(),
                        null,
                        null,
                        null
                ));
            }

            if (eventType.isCandleEvent()) {
                if (metaToken <= 0L) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, eventType + " requires instrumentToken > 0");
                }
                CandleDeserializationOutcome candleOutcome = candleDeserializer.deserialize(
                        payloadNode, metaToken, expectedCandleTimeframeCode
                );
                if (!candleOutcome.valid()) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, candleOutcome.errorMessage());
                }
                return EnvelopeDeserializationResult.ok(new IncomingMarketEvent(
                        metadata,
                        sourceTopic,
                        sourcePartition,
                        sourceOffset,
                        partitionKey,
                        consumerReceivedAt,
                        payloadNode,
                        null,
                        candleOutcome.payload(),
                        null,
                        null
                ));
            }

            if (eventType == UpstreamEventType.CANDLE_CORRECTED) {
                if (metaToken <= 0L) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, "CANDLE_CORRECTED requires instrumentToken > 0");
                }
                CandleCorrectionDeserializationOutcome correctionOutcome =
                        candleCorrectionDeserializer.deserialize(payloadNode, metaToken);
                if (!correctionOutcome.valid()) {
                    return EnvelopeDeserializationResult.invalid(eventId, metaToken, correctionOutcome.errorMessage());
                }
                return EnvelopeDeserializationResult.ok(new IncomingMarketEvent(
                        metadata,
                        sourceTopic,
                        sourcePartition,
                        sourceOffset,
                        partitionKey,
                        consumerReceivedAt,
                        payloadNode,
                        null,
                        null,
                        correctionOutcome.payload(),
                        null
                ));
            }

            if (eventType == UpstreamEventType.SYSTEM_MARKET_STATE) {
                SystemStatePayload sysPayload = parseSystemPayload(payloadNode, publishedAt);
                return EnvelopeDeserializationResult.ok(new IncomingMarketEvent(
                        metadata,
                        sourceTopic,
                        sourcePartition,
                        sourceOffset,
                        partitionKey,
                        consumerReceivedAt,
                        payloadNode,
                        null,
                        null,
                        null,
                        sysPayload
                ));
            }

            return EnvelopeDeserializationResult.invalid(eventId, metaToken, "Unsupported eventType for ingestion: " + eventType);

        } catch (Exception e) {
            return EnvelopeDeserializationResult.invalid(null, 0L, "Corrupt JSON envelope: " + e.getMessage());
        }
    }

    private SystemStatePayload parseSystemPayload(JsonNode payloadNode, Instant fallbackTime) {
        String eventName = NormalizedTickDeserializer.extractNullableText(payloadNode, "eventName");
        if (eventName == null) {
            eventName = NormalizedTickDeserializer.extractNullableText(payloadNode, "type");
        }
        String status = NormalizedTickDeserializer.extractNullableText(payloadNode, "status");
        String rawVersionId = NormalizedTickDeserializer.extractNullableText(payloadNode, "versionId");
        UUID versionId = null;
        if (rawVersionId != null) {
            try {
                versionId = UUID.fromString(rawVersionId);
            } catch (IllegalArgumentException ignored) {
            }
        }
        Instant ts = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "timestamp");
        String details = payloadNode.toString();
        return new SystemStatePayload(
                eventName != null ? eventName : "SYSTEM_EVENT",
                status != null ? status : "ACTIVE",
                versionId,
                ts != null ? ts : fallbackTime,
                details
        );
    }
}