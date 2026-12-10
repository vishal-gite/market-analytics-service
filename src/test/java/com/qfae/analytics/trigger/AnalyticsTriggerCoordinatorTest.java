package com.qfae.analytics.trigger;

import com.qfae.instrument.model.AnalyticsInstrument;
import com.qfae.instrument.model.UnderlyingMetadata;
import com.qfae.instrument.service.InstrumentRegistryService;
import com.qfae.marketstate.service.MarketStateService;
import com.qfae.pricing.service.OptionPricingService;
import com.qfae.publishing.service.OptionAnalyticsProcessingService;
import com.qfae.synchronization.freshness.StaleObservationPolicy;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class AnalyticsTriggerCoordinatorTest {

    @Test
    void classifiesOnlyAuthoritativeIndexMetadataAsUnderlyingIndex() {
        var registry = new SimpleMeterRegistry();
        AnalyticsTriggerCoordinator coordinator = new AnalyticsTriggerCoordinator(
                AnalyticsTriggerProperties.defaults(),
                mock(InstrumentRegistryService.class),
                mock(MarketStateService.class),
                mock(OptionAnalyticsProcessingService.class),
                mock(OptionPricingService.class),
                mock(StaleObservationPolicy.class),
                mock(AnalyticsTriggerWorkRepository.class),
                registry
        );
        UUID version = UUID.randomUUID();
        UnderlyingMetadata index = UnderlyingMetadata.createSpotIndex(
                1001, version, "NIFTY", "NIFTY", "NSE", new BigDecimal("0.05")
        );
        UnderlyingMetadata volatilityIndex = UnderlyingMetadata.createVolatilityIndex(
                1002, version, "INDIA VIX", "INDIA VIX", "NSE", new BigDecimal("0.05")
        );

        assertEquals(AnalyticsTriggerCoordinator.TickCategory.UNDERLYING_INDEX, coordinator.classify(index));
        assertEquals(AnalyticsTriggerCoordinator.TickCategory.OTHER_INSTRUMENT, coordinator.classify(volatilityIndex));
        assertEquals(AnalyticsTriggerCoordinator.TickCategory.UNKNOWN_INSTRUMENT, coordinator.classify((AnalyticsInstrument) null));

        coordinator.shutdown();
        registry.close();
    }
}
