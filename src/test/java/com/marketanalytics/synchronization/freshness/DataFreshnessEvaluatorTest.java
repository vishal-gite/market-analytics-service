package com.marketanalytics.synchronization.freshness;

import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DataFreshnessEvaluatorTest {

    @Test
    void rejectsFutureDatedUnderlyingObservation() {
        Instant valuationTime = Instant.parse("2026-11-10T09:30:00Z");
        UnderlyingMarketState state = mock(UnderlyingMarketState.class);
        InstrumentQuoteState quote = mock(InstrumentQuoteState.class);
        when(state.quoteState()).thenReturn(quote);
        when(quote.effectiveMarketTimestamp()).thenReturn(valuationTime.plusMillis(1));
        when(quote.ingressTimestamp()).thenReturn(valuationTime);
        when(quote.quoteQualityStatus()).thenReturn(InstrumentQuoteState.QuoteQualityStatus.VALID);

        DataFreshnessEvaluator evaluator = new DataFreshnessEvaluator(policy());

        var result = evaluator.evaluateUnderlyingSpot(state, valuationTime);

        assertFalse(result.fresh());
        assertTrue(result.age().isNegative());
        assertTrue(result.reason().contains("future"));
    }

    private StaleObservationPolicy policy() {
        return new StaleObservationPolicy(
                1000, 1000, 1000, 5000, 3000,
                5000, 5000, 3000, 5000, 15000,
                0.9, true
        );
    }
}
