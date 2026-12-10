package com.marketanalytics.publishing.kafka;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.mockito.ArgumentCaptor;

class AnalyticsKafkaPublisherTest {

    private final KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void publishesW3cChildContextAndRetainsValidTracestate() {
        CompletableFuture<SendResult<String, Object>> sent = new CompletableFuture<>();
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(sent);
        AnalyticsKafkaPublisher publisher = new AnalyticsKafkaPublisher(kafkaTemplate, mock(AnalyticsTopicResolver.class));
        String traceId = "1234567890";
        String parentSpanId = "0123456789abcdef";
        String parentTraceparent = "00-000000000000000000000000499602d2-" + parentSpanId + "-00";
        MDC.put("traceparent", parentTraceparent);
        MDC.put("tracestate", "vendor=value");

        publisher.publish("analytics.topic", "NIFTY", null, traceId);

        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<String, Object> record = recordCaptor.getValue();
        assertEquals(traceId, headerValue(record, "trace-id"));

        String traceparent = headerValue(record, "traceparent");
        assertEquals("00-000000000000000000000000499602d2-", traceparent.substring(0, 36));
        assertEquals("00", traceparent.substring(traceparent.length() - 2));
        String spanId = traceparent.substring(36, 52);
        assertNotEquals(parentSpanId, spanId);
        assertEquals("vendor=value", headerValue(record, "tracestate"));
    }

    @Test
    void doesNotPublishMalformedTracestate() {
        CompletableFuture<SendResult<String, Object>> sent = new CompletableFuture<>();
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(sent);
        AnalyticsKafkaPublisher publisher = new AnalyticsKafkaPublisher(kafkaTemplate, mock(AnalyticsTopicResolver.class));
        String traceId = "1234567890";
        MDC.put("traceparent", "00-000000000000000000000000499602d2-0123456789abcdef-01");
        MDC.put("tracestate", "vendor=value,vendor=duplicate");

        publisher.publish("analytics.topic", "NIFTY", null, traceId);

        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        assertNull(recordCaptor.getValue().headers().lastHeader("tracestate"));
    }

    private String headerValue(ProducerRecord<String, Object> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.US_ASCII);
    }
}
