package com.marketanalytics.ingestion.consumer;

import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer.EnvelopeDeserializationResult;
import com.marketanalytics.ingestion.handler.CandleEventHandler;
import com.marketanalytics.ingestion.handler.InvalidMarketEventHandler;
import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Dedicated Kafka consumer for Service 1's 5-minute candle topic ('marketdata.candles.5m').
 */
@Component
public class FiveMinuteCandleConsumer {

    private static final String EXPECTED_TIMEFRAME = "5m";

    private final MarketEventEnvelopeDeserializer envelopeDeserializer;
    private final EventDeduplicationService deduplicationService;
    private final CandleEventHandler candleEventHandler;
    private final InvalidMarketEventHandler invalidEventHandler;

    public FiveMinuteCandleConsumer(
            MarketEventEnvelopeDeserializer envelopeDeserializer,
            EventDeduplicationService deduplicationService,
            CandleEventHandler candleEventHandler,
            InvalidMarketEventHandler invalidEventHandler
    ) {
        this.envelopeDeserializer = envelopeDeserializer;
        this.deduplicationService = deduplicationService;
        this.candleEventHandler = candleEventHandler;
        this.invalidEventHandler = invalidEventHandler;
    }

    @KafkaListener(
            topics = "${analytics.ingestion.kafka.candles-5m-topic:marketdata.candles.5m}",
            groupId = "${analytics.ingestion.kafka.consumer-group-id:market-analytics-service-v1}",
            containerFactory = "candleKafkaListenerContainerFactory"
    )
    public void onFiveMinuteCandleMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        EventProcessingResult result = processRecord(record);
        if (result.shouldCommitOffset()) {
            acknowledgment.acknowledge();
        } else {
            throw new IllegalStateException("Retryable 5m candle ingestion failure: " + result.diagnosticMessage());
        }
    }

    public EventProcessingResult processRecord(ConsumerRecord<String, String> record) {
        EnvelopeDeserializationResult deserResult = envelopeDeserializer.deserializeEnvelope(
                record.value(),
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                EXPECTED_TIMEFRAME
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

        return candleEventHandler.handle(event);
    }
}