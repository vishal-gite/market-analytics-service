package com.marketanalytics.ingestion.config;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AnalyticsKafkaConsumerConfigTest {

    @Test
    void acceptsDlqPublicationOnlyAfterSuccessfulSendConfirmation() {
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        SendResult<String, String> result = mock(SendResult.class);
        when(kafkaTemplate.send("invalid-events", "key", "payload"))
                .thenReturn(CompletableFuture.completedFuture(result));

        AnalyticsKafkaConsumerConfig.sendToDlq(
                kafkaTemplate, "invalid-events", "key", "payload", 100
        );
    }

    @Test
    void propagatesAsynchronousDlqSendFailure() {
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker rejected send"));
        when(kafkaTemplate.send("invalid-events", "key", "payload")).thenReturn(failed);

        assertThrows(IllegalStateException.class, () -> AnalyticsKafkaConsumerConfig.sendToDlq(
                kafkaTemplate, "invalid-events", "key", "payload", 100
        ));
    }

    @Test
    void timesOutWhenDlqSendIsNeverConfirmed() {
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send("invalid-events", "key", "payload"))
                .thenReturn(new CompletableFuture<>());

        assertThrows(IllegalStateException.class, () -> AnalyticsKafkaConsumerConfig.sendToDlq(
                kafkaTemplate, "invalid-events", "key", "payload", 1
        ));
    }
}
