package com.marketanalytics.ingestion.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer.EnvelopeDeserializationResult;
import com.marketanalytics.ingestion.handler.InvalidMarketEventHandler;
import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.SystemStatePayload;
import com.marketanalytics.instrument.service.InstrumentRefreshService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Dedicated Kafka consumer for Service 1's system market state events ('marketdata.system.events').
 * Triggers InstrumentRefreshService (Module 2) whenever an upstream Instrument Master version update is announced.
 */
@Component
public class MarketStateEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(MarketStateEventConsumer.class);
    private static final Set<String> MARKET_SEGMENTS = Set.of(
            "NSE_EQUITY", "NSE_FNO", "BSE_EQUITY", "BSE_FNO", "MCX_COMMODITY"
    );
    private static final Set<String> MARKET_SESSION_STATES = Set.of(
            "CLOSED", "PRE_OPEN", "PRE_OPEN_BUFFER", "REGULAR_TRADING", "POST_CLOSE", "SPECIAL_SESSION"
    );

    private final MarketEventEnvelopeDeserializer envelopeDeserializer;
    private final ObjectMapper objectMapper;
    private final EventDeduplicationService deduplicationService;
    private final InstrumentRefreshService instrumentRefreshService;
    private final InvalidMarketEventHandler invalidEventHandler;

    public MarketStateEventConsumer(
            MarketEventEnvelopeDeserializer envelopeDeserializer,
            ObjectMapper objectMapper,
            EventDeduplicationService deduplicationService,
            InstrumentRefreshService instrumentRefreshService,
            InvalidMarketEventHandler invalidEventHandler
    ) {
        this.envelopeDeserializer = envelopeDeserializer;
        this.objectMapper = objectMapper;
        this.deduplicationService = deduplicationService;
        this.instrumentRefreshService = instrumentRefreshService;
        this.invalidEventHandler = invalidEventHandler;
    }

    @KafkaListener(
            topics = "${analytics.ingestion.kafka.system-events-topic:marketdata.system.events}",
            groupId = "${analytics.ingestion.kafka.consumer-group-id:market-analytics-service-v1}",
            containerFactory = "systemKafkaListenerContainerFactory"
    )
    public void onSystemMarketStateMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        EventProcessingResult result = processRecord(record);
        if (result.shouldCommitOffset()) {
            acknowledgment.acknowledge();
        } else {
            throw new IllegalStateException("Retryable system event ingestion failure: " + result.diagnosticMessage());
        }
    }

    public EventProcessingResult processRecord(ConsumerRecord<String, String> record) {
        JsonNode root;
        try {
            root = objectMapper.readTree(record.value());
        } catch (JsonProcessingException e) {
            return invalidEventHandler.handleInvalidEvent(
                    null, 0L, record.topic(), record.partition(), record.offset(),
                    record.key(), record.value(), "Invalid system event JSON: " + e.getMessage()
            );
        }
        if (root == null || !root.has("metadata")) {
            return processBareMarketStateTransition(record, root);
        }

        EnvelopeDeserializationResult deserResult = envelopeDeserializer.deserializeEnvelope(
                record.value(),
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                null
        );

        if (!deserResult.valid()) {
            return invalidEventHandler.handleInvalidEvent(
                    deserResult.extractedEventId(),
                    deserResult.extractedInstrumentToken(),
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    record.value(),
                    deserResult.validationFailureReason()
            );
        }

        IncomingMarketEvent event = deserResult.event();
        if (deduplicationService.isAlreadyProcessed(event.eventId())) {
            return EventProcessingResult.duplicateSkipped(
                    event.eventId(),
                    event.instrumentToken(),
                    record.topic(),
                    record.partition(),
                    record.offset()
            );
        }

        try {
            SystemStatePayload payload = event.systemPayload();
            log.info("Processed upstream system market state event [eventId={}, name={}, status={}, masterVersionId={}]",
                    event.eventId(),
                    payload != null ? payload.eventName() : "UNKNOWN",
                    payload != null ? payload.stateStatus() : "UNKNOWN",
                    payload != null ? payload.activeMasterVersionId() : null);

            if (payload != null && (payload.activeMasterVersionId() != null
                    || (payload.eventName() != null && payload.eventName().toUpperCase().contains("INSTRUMENT")))) {
                instrumentRefreshService.forceRefreshCatalog();
            }

            deduplicationService.markProcessedWithDefaultTtl(event.eventId());

            return EventProcessingResult.success(
                    event.eventId(),
                    event.instrumentToken(),
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    "System market state event processed"
            );
        } catch (Exception e) {
            log.error("Retryable failure processing system market event [eventId={}]: {}",
                    event.eventId(), e.getMessage(), e);
            return EventProcessingResult.retryableFailure(
                    event.eventId(),
                    event.instrumentToken(),
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    "Exception processing system event: " + e.getMessage()
            );
        }
    }

    private EventProcessingResult processBareMarketStateTransition(
                ConsumerRecord<String, String> record,
                JsonNode root
        ) {
            String segment = text(root, "segment");
            String newState = text(root, "newState");
            String transitionTimestamp = text(root, "transitionTimestamp");
            String tradingDate = text(root, "tradingDate");
            UUID eventId = UUID.nameUUIDFromBytes(
                    (record.topic() + ":" + record.partition() + ":" + record.offset()).getBytes(StandardCharsets.UTF_8)
            );

            try {
                if (root == null || !root.isObject() || segment == null || newState == null || transitionTimestamp == null) {
                    throw new IllegalArgumentException("Required segment, newState, or transitionTimestamp is missing");
                }
                if (!MARKET_SEGMENTS.contains(segment.toUpperCase(Locale.ROOT))
                        || !MARKET_SESSION_STATES.contains(newState.toUpperCase(Locale.ROOT))) {
                    throw new IllegalArgumentException("Unknown segment or market session state");
                }
                Instant.parse(transitionTimestamp);
                if (tradingDate != null) {
                    LocalDate.parse(tradingDate);
                }
            } catch (RuntimeException e) {
                return invalidEventHandler.handleInvalidEvent(
                        eventId, 0L, record.topic(), record.partition(), record.offset(),
                        record.key(), record.value(), "Invalid Service 1 market-state event: " + e.getMessage()
                );
            }

            if (deduplicationService.isAlreadyProcessed(eventId)) {
                return EventProcessingResult.duplicateSkipped(
                        eventId, 0L, record.topic(), record.partition(), record.offset()
                );
            }

            deduplicationService.markProcessedWithDefaultTtl(eventId);
            log.info("Processed Service 1 market-state transition [segment={}, newState={}, timestamp={}, tradingDate={}]",
                    segment, newState, transitionTimestamp, tradingDate);
            return EventProcessingResult.success(
                    eventId, 0L, record.topic(), record.partition(), record.offset(),
                    "Bare Service 1 market-state transition processed"
            );
        }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}