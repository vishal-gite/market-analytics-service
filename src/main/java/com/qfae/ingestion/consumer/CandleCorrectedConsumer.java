package com.qfae.ingestion.consumer;

import com.qfae.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.qfae.ingestion.deserializer.MarketEventEnvelopeDeserializer.EnvelopeDeserializationResult;
import com.qfae.ingestion.handler.CandleCorrectionEventHandler;
import com.qfae.ingestion.handler.InvalidMarketEventHandler;
import com.qfae.ingestion.idempotency.EventDeduplicationService;
import com.qfae.ingestion.model.EventProcessingResult;
import com.qfae.ingestion.model.IncomingMarketEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Dedicated Kafka consumer for Service 1's candle-correction topic
 * ('marketdata.candles.corrected', G2/X2). Mirrors {@link OneMinuteCandleConsumer}'s
 * deserialize -> dedupe -> handle -> acknowledge pattern.
 */
@Component
public class CandleCorrectedConsumer {

    private final MarketEventEnvelopeDeserializer envelopeDeserializer;
    private final EventDeduplicationService deduplicationService;
    private final CandleCorrectionEventHandler candleCorrectionEventHandler;
    private final InvalidMarketEventHandler invalidEventHandler;

    public CandleCorrectedConsumer(
            MarketEventEnvelopeDeserializer envelopeDeserializer,
            EventDeduplicationService deduplicationService,
            CandleCorrectionEventHandler candleCorrectionEventHandler,
            InvalidMarketEventHandler invalidEventHandler
    ) {
        this.envelopeDeserializer = envelopeDeserializer;
        this.deduplicationService = deduplicationService;
        this.candleCorrectionEventHandler = candleCorrectionEventHandler;
        this.invalidEventHandler = invalidEventHandler;
    }

    @KafkaListener(
            topics = "${qfae.ingestion.kafka.candles-corrected-topic:marketdata.candles.corrected}",
            groupId = "${qfae.ingestion.kafka.consumer-group-id:qfae-v1}",
            containerFactory = "candleKafkaListenerContainerFactory"
    )
    public void onCandleCorrectedMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        EventProcessingResult result = processRecord(record);
        if (result.shouldCommitOffset()) {
            acknowledgment.acknowledge();
        } else {
            throw new IllegalStateException("Retryable candle-correction ingestion failure: " + result.diagnosticMessage());
        }
    }

    public EventProcessingResult processRecord(ConsumerRecord<String, String> record) {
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

        return candleCorrectionEventHandler.handle(event);
    }
}
