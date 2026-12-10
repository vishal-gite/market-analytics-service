package com.marketanalytics.ingestion.consumer;

import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer.EnvelopeDeserializationResult;
import com.marketanalytics.ingestion.handler.InvalidMarketEventHandler;
import com.marketanalytics.ingestion.handler.NormalizedTickEventHandler;
import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;
import com.marketanalytics.observability.tracing.TraceHeaderSupport;

import java.nio.charset.StandardCharsets;

/**
 * Kafka consumer for Service 1's 'marketdata.ticks.normalized' topic.
 * Preserves per-token partition ordering and commits offsets strictly after recoverable state updates.
 */
@Component
public class NormalizedTickConsumer {

    private final MarketEventEnvelopeDeserializer envelopeDeserializer;
    private final EventDeduplicationService deduplicationService;
    private final NormalizedTickEventHandler tickEventHandler;
    private final InvalidMarketEventHandler invalidEventHandler;
    private final NumericTraceIdAllocator traceIdAllocator;

    public NormalizedTickConsumer(
            MarketEventEnvelopeDeserializer envelopeDeserializer,
            EventDeduplicationService deduplicationService,
            NormalizedTickEventHandler tickEventHandler,
            InvalidMarketEventHandler invalidEventHandler,
            NumericTraceIdAllocator traceIdAllocator
    ) {
        this.envelopeDeserializer = envelopeDeserializer;
        this.deduplicationService = deduplicationService;
        this.tickEventHandler = tickEventHandler;
        this.invalidEventHandler = invalidEventHandler;
        this.traceIdAllocator = traceIdAllocator;
    }

    @KafkaListener(
            topics = "${analytics.ingestion.kafka.normalized-ticks-topic:marketdata.ticks.normalized}",
            groupId = "${analytics.ingestion.kafka.consumer-group-id:market-analytics-service-v1}",
            containerFactory = "tickKafkaListenerContainerFactory"
    )
    public void onNormalizedTickMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        EventProcessingResult result = processRecord(record);
        if (result.shouldCommitOffset()) {
            acknowledgment.acknowledge();
        } else {
            throw new IllegalStateException("Retryable tick ingestion failure: " + result.diagnosticMessage());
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
        String headerTraceId = headerValue(record, "trace-id");
        String envelopeTraceId = deserResult.valid() ? deserResult.event().metadata().traceId() : null;
        String traceId = TraceHeaderSupport.validTraceId(headerTraceId)
                ? headerTraceId
                : TraceHeaderSupport.validTraceId(envelopeTraceId) ? envelopeTraceId : null;
        if (traceId == null || (headerTraceId != null && envelopeTraceId != null
                && TraceHeaderSupport.validTraceId(headerTraceId)
                && TraceHeaderSupport.validTraceId(envelopeTraceId)
                && !headerTraceId.equals(envelopeTraceId))) {
            traceId = traceIdAllocator.nextId();
        }
        TraceHeaderSupport.Context trace = TraceHeaderSupport.child(
                traceId, headerValue(record, "traceparent"), headerValue(record, "tracestate"));
        MDC.put("traceId", trace.traceId());
        MDC.put("spanId", trace.spanId());
        MDC.put("traceparent", trace.traceparent());
        if (trace.parentSpanId() != null) {
            MDC.put("parentSpanId", trace.parentSpanId());
        } else {
            MDC.remove("parentSpanId");
        }
        if (trace.tracestate() != null) {
            MDC.put("tracestate", trace.tracestate());
        } else {
            MDC.remove("tracestate");
        }
        try {
            if (deserResult.valid()) {
                MDC.put("eventId", deserResult.event().metadata().eventId().toString());
                MDC.put("instrumentToken", String.valueOf(deserResult.event().instrumentToken()));
            }
            return processDeserialized(record, deserResult);
        } finally {
            MDC.remove("traceId");
            MDC.remove("spanId");
            MDC.remove("traceparent");
            MDC.remove("tracestate");
            MDC.remove("parentSpanId");
            MDC.remove("eventId");
            MDC.remove("instrumentToken");
        }
    }

    private EventProcessingResult processDeserialized(
            ConsumerRecord<String, String> record,
            EnvelopeDeserializationResult deserResult
    ) {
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

        return tickEventHandler.handle(event);
    }

    private String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null : new String(header.value(), StandardCharsets.US_ASCII);
    }
}