package com.qfae.ingestion.handler;

import com.qfae.ingestion.idempotency.EventDeduplicationService;
import com.qfae.ingestion.model.IncomingMarketEvent;
import com.qfae.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import com.qfae.ingestion.model.IncomingMarketEvent.EnvelopeMetadata;
import com.qfae.ingestion.model.IncomingMarketEvent.UpstreamEventType;
import com.qfae.instrument.service.InstrumentRegistryService;
import com.qfae.marketstate.service.MarketStateService;
import com.qfae.volatility.realized.RealizedVolatilityService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class CandleEventHandlerSyntheticCandleTest {

    @Test
    void syntheticCandleIsFilteredBeforeLiveMarketCalculations() {
        InstrumentRegistryService instruments = mock(InstrumentRegistryService.class);
        MarketStateService marketState = mock(MarketStateService.class);
        RealizedVolatilityService volatility = mock(RealizedVolatilityService.class);
        EventDeduplicationService deduplication = mock(EventDeduplicationService.class);
        CandleEventHandler handler = new CandleEventHandler(
                instruments, marketState, volatility, deduplication
        );
        UUID eventId = UUID.randomUUID();
        Instant start = Instant.parse("2026-11-12T04:00:00Z");
        CandleBarPayload candle = new CandleBarPayload(
                12345L, start, start.plusSeconds(60), "1m",
                new BigDecimal("100"), new BigDecimal("101"), new BigDecimal("99"),
                new BigDecimal("100"), 0L, null, 0, true, true, start.plusSeconds(60)
        );
        IncomingMarketEvent event = new IncomingMarketEvent(
                new EnvelopeMetadata(eventId, UpstreamEventType.CANDLE_ONE_MINUTE,
                        "CANDLE_ONE_MINUTE", 1, 12345L, null, null, start.plusSeconds(60)),
                "marketdata.candles.1m", 0, 7L, "12345", start.plusSeconds(60),
                null, null, candle, null, null
        );

        var result = handler.handle(event);

        assertEquals(
                com.qfae.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus
                        .FILTERED_SYNTHETIC_OR_UNCLOSED_CANDLE,
                result.status()
        );
        verify(deduplication).markProcessedWithDefaultTtl(eventId);
        verifyNoInteractions(instruments, marketState, volatility);
    }
}
