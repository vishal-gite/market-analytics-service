package com.marketanalytics.ingestion.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaListenerStartupCoordinatorTest {

    @Test
    void readinessIsDownBeforeBrokerProbeAndListenerStartup() {
        KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
        when(registry.getListenerContainers()).thenReturn(List.of());

        KafkaListenerStartupCoordinator coordinator =
                new KafkaListenerStartupCoordinator(registry, "unavailable:9092");

        assertEquals(Status.DOWN, coordinator.health().getStatus());
    }
}
