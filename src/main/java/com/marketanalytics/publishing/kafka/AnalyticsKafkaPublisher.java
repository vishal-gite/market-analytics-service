package com.marketanalytics.publishing.kafka;

import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.MDC;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.nio.charset.StandardCharsets;
import com.marketanalytics.observability.tracing.TraceHeaderSupport;

@Component
public class AnalyticsKafkaPublisher {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsKafkaPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AnalyticsTopicResolver topicResolver;

    public AnalyticsKafkaPublisher(
            @Qualifier("kafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            AnalyticsTopicResolver topicResolver
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicResolver = topicResolver;
    }

    public CompletableFuture<SendResult<String, Object>> publish(AnalyticsEventEnvelope<?> envelope) {
        String topic = topicResolver.resolveTopic(envelope.metadata().eventType());
        String partitionKey = envelope.metadata().underlyingSymbol() != null
                ? envelope.metadata().underlyingSymbol()
                : String.valueOf(envelope.metadata().instrumentToken());
        return publish(topic, partitionKey, envelope);
    }

    public CompletableFuture<SendResult<String, Object>> publish(
            String topic,
            String partitionKey,
            AnalyticsEventEnvelope<?> envelope
    ) {
        return publish(topic, partitionKey, envelope, MDC.get("traceId"));
    }

    public CompletableFuture<SendResult<String, Object>> publish(
            String topic,
            String partitionKey,
            AnalyticsEventEnvelope<?> envelope,
            String traceId
    ) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, partitionKey, envelope);
        if (TraceHeaderSupport.validTraceId(traceId)) {
            TraceHeaderSupport.Context trace = TraceHeaderSupport.child(
                    traceId, MDC.get("traceparent"), MDC.get("tracestate"));
            record.headers().add(new RecordHeader("trace-id",
                    traceId.getBytes(StandardCharsets.US_ASCII)));
            record.headers().add(new RecordHeader("traceparent",
                    trace.traceparent().getBytes(StandardCharsets.US_ASCII)));
            if (trace.tracestate() != null) {
                record.headers().add(new RecordHeader("tracestate",
                        trace.tracestate().getBytes(StandardCharsets.US_ASCII)));
            }
        }
        return kafkaTemplate.send(record);
    }
}