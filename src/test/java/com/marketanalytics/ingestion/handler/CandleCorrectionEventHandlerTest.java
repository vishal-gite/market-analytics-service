package com.marketanalytics.ingestion.handler;

import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleCorrectionPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.EnvelopeMetadata;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamEventType;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.ResolutionStatus;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.marketanalytics.volatility.realized.RealizedVolatilityService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CandleCorrectionEventHandlerTest {

    @Test
    void appliesCorrectedCandleToRealizedVolatilityTimelineNotLiveMarketState() {
        InstrumentRegistryService instruments = mock(InstrumentRegistryService.class);
        RealizedVolatilityService volatility = mock(RealizedVolatilityService.class);
        EventDeduplicationService deduplication = mock(EventDeduplicationService.class);

        CandleCorrectionEventHandler handler = new CandleCorrectionEventHandler(instruments, volatility, deduplication);

        UnderlyingMetadata underlying = UnderlyingMetadata.createSpotIndex(
                256265, UUID.randomUUID(), "NIFTY", "NIFTY", "NSE", new BigDecimal("0.05")
        );
        when(instruments.resolveLiveTickInstrument(256265)).thenReturn(
                new InstrumentResolutionResult(256265, ResolutionStatus.RESOLVED_ACTIVE, underlying, "resolved")
        );
        when(volatility.recordCandleBar(anyString(), org.mockito.ArgumentMatchers.any())).thenReturn(true);

        UUID eventId = UUID.randomUUID();
        UUID correctionId = UUID.randomUUID();
        Instant bucketStart = Instant.parse("2026-11-12T04:00:00Z");
        Instant bucketEnd = bucketStart.plusSeconds(60);

        CandleBarPayload original = new CandleBarPayload(
                256265, bucketStart, bucketEnd, "1m",
                new BigDecimal("100"), new BigDecimal("101"), new BigDecimal("99"),
                new BigDecimal("100"), 10L, null, 5, true, false, bucketEnd
        );
        CandleBarPayload corrected = new CandleBarPayload(
                256265, bucketStart, bucketEnd, "1m",
                new BigDecimal("100"), new BigDecimal("103"), new BigDecimal("99"),
                new BigDecimal("102.5"), 12L, null, 6, true, false, bucketEnd
        );
        CandleCorrectionPayload correctionPayload = new CandleCorrectionPayload(
                correctionId, 256265, bucketStart, "1m", original, corrected,
                "LATE_TICK_ARRIVAL", bucketEnd.plusSeconds(5)
        );

        IncomingMarketEvent event = new IncomingMarketEvent(
                new EnvelopeMetadata(eventId, UpstreamEventType.CANDLE_CORRECTED,
                        "CANDLE_CORRECTED", 1, 256265, null, null, bucketEnd.plusSeconds(5)),
                "marketdata.candles.corrected", 0, 42L, "256265", bucketEnd.plusSeconds(5),
                null, null, null, correctionPayload, null
        );

        var result = handler.handle(event);

        assertTrue(result.shouldCommitOffset());
        ArgumentCaptor<OhlcBarObservation> barCaptor = ArgumentCaptor.forClass(OhlcBarObservation.class);
        verify(volatility).recordCandleBar(org.mockito.ArgumentMatchers.eq("NIFTY"), barCaptor.capture());
        assertEquals(0, new BigDecimal("102.5").compareTo(barCaptor.getValue().close()));
        verify(deduplication).markProcessedWithDefaultTtl(eventId);
    }

    @Test
    void unknownInstrumentIsFilteredWithoutTouchingVolatilityService() {
        InstrumentRegistryService instruments = mock(InstrumentRegistryService.class);
        RealizedVolatilityService volatility = mock(RealizedVolatilityService.class);
        EventDeduplicationService deduplication = mock(EventDeduplicationService.class);
        CandleCorrectionEventHandler handler = new CandleCorrectionEventHandler(instruments, volatility, deduplication);

        when(instruments.resolveLiveTickInstrument(999L)).thenReturn(
                new InstrumentResolutionResult(999L, ResolutionStatus.UNKNOWN_QUARANTINED, null, "unknown token")
        );

        Instant bucketStart = Instant.parse("2026-11-12T04:00:00Z");
        Instant bucketEnd = bucketStart.plusSeconds(60);
        CandleBarPayload bar = new CandleBarPayload(
                999, bucketStart, bucketEnd, "1m",
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                1L, null, 1, true, false, bucketEnd
        );
        CandleCorrectionPayload correctionPayload = new CandleCorrectionPayload(
                UUID.randomUUID(), 999, bucketStart, "1m", bar, bar, "reason", bucketEnd
        );
        IncomingMarketEvent event = new IncomingMarketEvent(
                new EnvelopeMetadata(UUID.randomUUID(), UpstreamEventType.CANDLE_CORRECTED,
                        "CANDLE_CORRECTED", 1, 999, null, null, bucketEnd),
                "marketdata.candles.corrected", 0, 1L, "999", bucketEnd,
                null, null, null, correctionPayload, null
        );

        handler.handle(event);

        verifyNoInteractions(volatility);
    }
}
