package com.marketanalytics.instrument.service;

import com.marketanalytics.instrument.registry.InstrumentRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class InstrumentMasterHealthIndicatorTest {

    @Test
    void remainsDownUntilAValidCatalogIsActive() {
        InstrumentRegistry registry = mock(InstrumentRegistry.class);
        when(registry.getActiveMasterVersion()).thenReturn(Optional.empty());
        when(registry.getAllActiveInstruments()).thenReturn(List.of());

        InstrumentMasterHealthIndicator indicator = new InstrumentMasterHealthIndicator(registry);

        assertEquals(Status.DOWN, indicator.health().getStatus());
    }
}
