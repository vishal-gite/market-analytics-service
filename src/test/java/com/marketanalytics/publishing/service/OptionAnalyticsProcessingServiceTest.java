package com.marketanalytics.publishing.service;

import com.marketanalytics.greeks.service.GreeksCalculationService;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.quality.service.AnalyticsQualityService;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OptionAnalyticsProcessingServiceTest {

    @Test
    void doesNotCalculateOrPublishWhenSynchronizationRejectsTheMarketState() {
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        MarketStateService marketStateService = mock(MarketStateService.class);
        OptionPricingService pricingService = mock(OptionPricingService.class);
        GreeksCalculationService greeksService = mock(GreeksCalculationService.class);
        AnalyticsQualityService qualityService = mock(AnalyticsQualityService.class);
        AnalyticsPublicationFacade publicationFacade = mock(AnalyticsPublicationFacade.class);
        OptionAnalyticsProcessingService processingService = new OptionAnalyticsProcessingService(
                snapshotBuilder,
                marketStateService,
                pricingService,
                greeksService,
                qualityService,
                publicationFacade
        );
        when(snapshotBuilder.buildOptionPricingSnapshot(42L, Instant.parse("2026-11-10T09:30:00Z")))
                .thenReturn(SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_MISSING_INPUTS,
                        Set.of(),
                        Duration.ZERO,
                        Duration.ofSeconds(2),
                        "missing option state"
                ));

        var result = processingService.processOption(42L, Instant.parse("2026-11-10T09:30:00Z"));

        assertFalse(result.available());
        assertEquals(SynchronizationStatus.REJECTED_MISSING_INPUTS, result.synchronizationStatus());
        assertEquals("missing option state", result.diagnosticMessage());
        verify(pricingService, never()).computeOptionPricing(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong());
        verify(greeksService, never()).calculateFromSnapshotAndPricing(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any()
        );
        verify(publicationFacade, never()).publishPricing(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any()
        );
    }
}
