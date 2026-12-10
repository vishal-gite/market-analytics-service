package com.marketanalytics.publishing.service;

import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.model.AnalyticsEventType;
import com.marketanalytics.publishing.model.AnalyticsPublicationPayload;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.quality.service.AnalyticsQualityService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AnalyticsPublicationFacadeTest {

    @Mock
    private AnalyticsPublicationService publicationService;

    @Mock
    private AnalyticsQualityService qualityService;

    @Mock
    private OptionChainSnapshot optionChain;

    @Mock
    private LiquiditySnapshot liquidity;

    @InjectMocks
    private AnalyticsPublicationFacade facade;

    @Test
    void optionChainPublishesQualityAndUsesAggregateMetadataWithoutInventingInstrumentToken() {
        UUID snapshotId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant marketAsOf = Instant.parse("2025-01-02T04:00:00Z");
        Instant calculatedAt = marketAsOf.plusSeconds(1);
        MetricQualityResult quality = quality("OPTION_CHAIN");
        when(optionChain.withPublishedAt(any())).thenReturn(optionChain);
        when(optionChain.snapshotId()).thenReturn(snapshotId);
        when(optionChain.underlyingSymbol()).thenReturn("NIFTY");
        when(optionChain.marketAsOfTimestamp()).thenReturn(marketAsOf);
        when(optionChain.calculatedAt()).thenReturn(calculatedAt);
        when(optionChain.sourceEventIds()).thenReturn(List.of(eventId));
        when(optionChain.instrumentMasterVersionId()).thenReturn(null);
        when(qualityService.evaluateOptionChainCompleteness(optionChain.completeness())).thenReturn(quality);

        assertEquals(optionChain, facade.publishOptionChain(optionChain));

        ArgumentCaptor<AnalyticsEventEnvelope> envelopeCaptor =
                ArgumentCaptor.forClass(AnalyticsEventEnvelope.class);
        verify(publicationService).publishAndPersist(
                eq("option-chain:NIFTY:" + optionChain.expiryDate()),
                eq(optionChain),
                envelopeCaptor.capture()
        );
        AnalyticsEventEnvelope<?> envelope = envelopeCaptor.getValue();
        assertEquals(AnalyticsEventType.OPTIONS_CHAIN_UPDATED, envelope.metadata().eventType());
        assertEquals(null, envelope.metadata().instrumentToken());
        assertEquals(List.of(eventId), envelope.metadata().sourceEventIds());
        assertNotNull(envelope.metadata().eventId());
        AnalyticsPublicationPayload<?> payload = (AnalyticsPublicationPayload<?>) envelope.payload();
        assertEquals(optionChain, payload.analytics());
        assertEquals(quality, payload.quality());
    }

    @Test
    void liquidityPublicationCarriesItsInstrumentAndQualityResult() {
        UUID snapshotId = UUID.randomUUID();
        Instant marketAsOf = Instant.parse("2025-01-02T04:00:00Z");
        Instant calculatedAt = marketAsOf.plusSeconds(1);
        MetricQualityResult quality = quality("LIQUIDITY");
        when(liquidity.withPublishedAt(any())).thenReturn(liquidity);
        when(liquidity.snapshotId()).thenReturn(snapshotId);
        when(liquidity.instrumentToken()).thenReturn(123L);
        when(liquidity.underlyingSymbol()).thenReturn("NIFTY");
        when(liquidity.marketAsOfTimestamp()).thenReturn(marketAsOf);
        when(liquidity.calculatedAt()).thenReturn(calculatedAt);
        when(liquidity.sourceEventIds()).thenReturn(List.of());
        when(qualityService.evaluateLiquidity(liquidity.quality())).thenReturn(quality);

        assertEquals(liquidity, facade.publishLiquidity(liquidity));

        ArgumentCaptor<AnalyticsEventEnvelope> envelopeCaptor =
                ArgumentCaptor.forClass(AnalyticsEventEnvelope.class);
        verify(publicationService).publishAndPersist(
                eq("liquidity:123"),
                eq(liquidity),
                envelopeCaptor.capture()
        );
        AnalyticsEventEnvelope<?> envelope = envelopeCaptor.getValue();
        assertEquals(AnalyticsEventType.INSTRUMENT_LIQUIDITY_UPDATED, envelope.metadata().eventType());
        assertEquals(123L, envelope.metadata().instrumentToken());
        AnalyticsPublicationPayload<?> payload = (AnalyticsPublicationPayload<?>) envelope.payload();
        assertEquals(liquidity, payload.analytics());
        assertEquals(quality, payload.quality());
    }

    private static MetricQualityResult quality(String metricName) {
        return new MetricQualityResult(
                metricName,
                AnalyticsQualityStatus.VALID,
                "valid",
                java.util.Set.of(),
                null,
                Instant.parse("2025-01-02T04:00:02Z"),
                "test"
        );
    }
}
