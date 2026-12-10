package com.marketanalytics.synchronization.aligner;

import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.MarketTimestampSource;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator.FreshnessCheckResult;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UnderlyingOptionAlignerTest {

    @Test
    void evaluatesQuoteFreshnessAtTheRequestedValuationTime() {
        DataFreshnessEvaluator freshnessEvaluator = mock(DataFreshnessEvaluator.class);
        StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        UnderlyingMarketState underlying = mock(UnderlyingMarketState.class);
        OptionMarketState option = mock(OptionMarketState.class);
        InstrumentQuoteState spotQuote = mock(InstrumentQuoteState.class);
        InstrumentQuoteState optionQuote = mock(InstrumentQuoteState.class);
        Instant marketTimestamp = Instant.parse("2026-11-10T09:30:00Z");
        Instant valuationTimestamp = marketTimestamp.plusSeconds(60);

        when(policy.getMaxSpotOptionSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.isRejectStalePricingInputs()).thenReturn(true);
        when(underlying.underlyingSymbol()).thenReturn("NIFTY");
        when(underlying.exchangeTimestamp()).thenReturn(marketTimestamp);
        when(underlying.quoteState()).thenReturn(spotQuote);
        when(spotQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(spotQuote.exchangeTimestamp()).thenReturn(marketTimestamp);
        when(option.underlyingSymbol()).thenReturn("NIFTY");
        when(option.exchangeTimestamp()).thenReturn(marketTimestamp);
        when(option.quoteState()).thenReturn(optionQuote);
        when(optionQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(optionQuote.exchangeTimestamp()).thenReturn(marketTimestamp);
        when(freshnessEvaluator.evaluateUnderlyingSpot(underlying, valuationTimestamp))
                .thenReturn(new FreshnessCheckResult(
                        false,
                        marketTimestamp,
                        valuationTimestamp,
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        "Underlying spot is stale"
                ));

        UnderlyingOptionAligner aligner = new UnderlyingOptionAligner(freshnessEvaluator, policy, new SimpleMeterRegistry());
        var result = aligner.alignForPricingAndGreeks(
                underlying,
                option,
                null,
                null,
                valuationTimestamp
        );

        assertEquals(SynchronizationStatus.REJECTED_STALE_UNDERLYING, result.status());
        verify(freshnessEvaluator).evaluateUnderlyingSpot(underlying, valuationTimestamp);
        verify(freshnessEvaluator, never()).evaluateOptionQuote(option, valuationTimestamp);
    }

    @Test
    void rejectsOptionFuturesPairSkewEvenWhenBothSpotPairChecksPass() {
        DataFreshnessEvaluator freshnessEvaluator = mock(DataFreshnessEvaluator.class);
        StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        UnderlyingMarketState underlying = mock(UnderlyingMarketState.class);
        OptionMarketState option = mock(OptionMarketState.class);
        FuturesMarketState futures = mock(FuturesMarketState.class);
        InstrumentQuoteState spotQuote = mock(InstrumentQuoteState.class);
        InstrumentQuoteState optionQuote = mock(InstrumentQuoteState.class);
        InstrumentQuoteState futuresQuote = mock(InstrumentQuoteState.class);
        Instant spotTime = Instant.parse("2026-11-10T09:30:00Z");
        Instant optionTime = spotTime.plusMillis(800);
        Instant futuresTime = spotTime.minusMillis(800);
        Instant valuationTime = spotTime.plusMillis(900);
        LocalDate expiry = LocalDate.of(2026, 11, 26);

        when(policy.getMaxSpotOptionSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.getMaxSpotFuturesSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.getMaxOptionFuturesSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.getMaxFuturesQuoteAge()).thenReturn(Duration.ofSeconds(5));
        when(policy.getMaxOptionQuoteAge()).thenReturn(Duration.ofSeconds(5));
        when(policy.isRejectStalePricingInputs()).thenReturn(true);
        when(underlying.underlyingSymbol()).thenReturn("NIFTY");
        when(underlying.exchangeTimestamp()).thenReturn(spotTime);
        when(spotQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(spotQuote.exchangeTimestamp()).thenReturn(spotTime);
        when(underlying.ingressTimestamp()).thenReturn(spotTime);
        when(underlying.quoteState()).thenReturn(spotQuote);
        when(spotQuote.ingressTimestamp()).thenReturn(spotTime);
        when(option.underlyingSymbol()).thenReturn("NIFTY");
        when(option.exchangeTimestamp()).thenReturn(optionTime);
        when(optionQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(optionQuote.exchangeTimestamp()).thenReturn(optionTime);
        when(option.expiryDate()).thenReturn(expiry);
        when(option.quoteState()).thenReturn(optionQuote);
        when(optionQuote.quoteQualityStatus()).thenReturn(InstrumentQuoteState.QuoteQualityStatus.VALID);
        when(optionQuote.hasValidTwoSidedBestQuote()).thenReturn(true);
        when(optionQuote.ingressTimestamp()).thenReturn(optionTime);
        when(futures.underlyingSymbol()).thenReturn("NIFTY");
        when(futures.expiryDate()).thenReturn(expiry);
        when(futures.exchangeTimestamp()).thenReturn(futuresTime);
        when(futures.quoteState()).thenReturn(futuresQuote);
        when(futuresQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(futuresQuote.exchangeTimestamp()).thenReturn(futuresTime);
        when(futuresQuote.ingressTimestamp()).thenReturn(futuresTime);
        when(futures.isFreshAt(valuationTime, Duration.ofSeconds(5))).thenReturn(true);
        when(freshnessEvaluator.evaluateUnderlyingSpot(underlying, valuationTime))
                .thenReturn(fresh(spotTime, valuationTime));
        when(freshnessEvaluator.evaluateOptionQuote(option, valuationTime))
                .thenReturn(fresh(optionTime, valuationTime));
        when(freshnessEvaluator.evaluateOptionDepth(option, valuationTime))
                .thenReturn(fresh(optionTime, valuationTime));
        when(freshnessEvaluator.computeAbsoluteSkew(spotTime, optionTime))
                .thenReturn(Duration.ofMillis(800));
        when(freshnessEvaluator.computeAbsoluteSkew(spotTime, futuresTime))
                .thenReturn(Duration.ofMillis(800));
        when(freshnessEvaluator.computeAbsoluteSkew(optionTime, futuresTime))
                .thenReturn(Duration.ofMillis(1600));

        var result = new UnderlyingOptionAligner(freshnessEvaluator, policy, new SimpleMeterRegistry())
                .alignForPricingAndGreeks(underlying, option, futures, null, valuationTime);

        assertEquals(SynchronizationStatus.REJECTED_EXCESSIVE_SKEW, result.status());
        assertTrue(result.flags().contains(SynchronizationResult.SynchronizationFlag.OPTION_FUTURES_SKEW_EXCEEDED));
        verify(freshnessEvaluator).computeAbsoluteSkew(spotTime, optionTime);
        verify(freshnessEvaluator).computeAbsoluteSkew(spotTime, futuresTime);
        verify(freshnessEvaluator).computeAbsoluteSkew(optionTime, futuresTime);
    }

    @Test
    void rejectsMissingBestBidOrAskBeforePricing() {
        DataFreshnessEvaluator freshnessEvaluator = mock(DataFreshnessEvaluator.class);
        StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        UnderlyingMarketState underlying = mock(UnderlyingMarketState.class);
        OptionMarketState option = mock(OptionMarketState.class);
        InstrumentQuoteState quote = mock(InstrumentQuoteState.class);
        Instant time = Instant.parse("2026-11-10T09:30:00Z");
        when(policy.getMaxSpotOptionSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.isRejectStalePricingInputs()).thenReturn(true);
        when(underlying.underlyingSymbol()).thenReturn("NIFTY");
        when(underlying.exchangeTimestamp()).thenReturn(time);
        when(underlying.quoteState()).thenReturn(mock(InstrumentQuoteState.class));
        when(underlying.quoteState().timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(underlying.quoteState().exchangeTimestamp()).thenReturn(time);
        when(option.underlyingSymbol()).thenReturn("NIFTY");
        when(option.exchangeTimestamp()).thenReturn(time);
        when(option.quoteState()).thenReturn(quote);
        when(quote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(quote.exchangeTimestamp()).thenReturn(time);
        when(quote.quoteQualityStatus()).thenReturn(InstrumentQuoteState.QuoteQualityStatus.PARTIAL);
        when(quote.hasValidTwoSidedBestQuote()).thenReturn(false);
        when(freshnessEvaluator.evaluateUnderlyingSpot(underlying, time)).thenReturn(fresh(time, time));
        when(freshnessEvaluator.evaluateOptionQuote(option, time)).thenReturn(fresh(time, time));

        var result = new UnderlyingOptionAligner(freshnessEvaluator, policy, new SimpleMeterRegistry())
                .alignForPricingAndGreeks(underlying, option, null, null, time);

        assertEquals(SynchronizationStatus.REJECTED_INVALID_QUOTE_QUALITY, result.status());
    }

    @Test
    void rejectsStaleBidAskEvenWhenLastTradeAndSpotAreFresh() {
        DataFreshnessEvaluator freshnessEvaluator = mock(DataFreshnessEvaluator.class);
        StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        UnderlyingMarketState underlying = mock(UnderlyingMarketState.class);
        OptionMarketState option = mock(OptionMarketState.class);
        InstrumentQuoteState quote = mock(InstrumentQuoteState.class);
        Instant time = Instant.parse("2026-11-10T09:30:00Z");
        when(policy.getMaxSpotOptionSkew()).thenReturn(Duration.ofSeconds(1));
        when(policy.getMaxOptionDepthAge()).thenReturn(Duration.ofSeconds(3));
        when(policy.isRejectStalePricingInputs()).thenReturn(false);
        when(underlying.underlyingSymbol()).thenReturn("NIFTY");
        when(underlying.exchangeTimestamp()).thenReturn(time);
        when(underlying.ingressTimestamp()).thenReturn(time);
        InstrumentQuoteState spotQuote = mock(InstrumentQuoteState.class);
        when(underlying.quoteState()).thenReturn(spotQuote);
        when(spotQuote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(spotQuote.exchangeTimestamp()).thenReturn(time);
        when(spotQuote.ingressTimestamp()).thenReturn(time);
        when(option.underlyingSymbol()).thenReturn("NIFTY");
        when(option.exchangeTimestamp()).thenReturn(time);
        when(option.quoteState()).thenReturn(quote);
        when(quote.timestampSource()).thenReturn(MarketTimestampSource.EXCHANGE_WIRE);
        when(quote.exchangeTimestamp()).thenReturn(time);
        when(quote.quoteQualityStatus()).thenReturn(InstrumentQuoteState.QuoteQualityStatus.VALID);
        when(quote.hasValidTwoSidedBestQuote()).thenReturn(true);
        when(quote.ingressTimestamp()).thenReturn(time);
        when(freshnessEvaluator.evaluateUnderlyingSpot(underlying, time)).thenReturn(fresh(time, time));
        when(freshnessEvaluator.evaluateOptionQuote(option, time)).thenReturn(fresh(time, time));
        when(freshnessEvaluator.evaluateOptionDepth(option, time)).thenReturn(
                new FreshnessCheckResult(false, time.minusSeconds(10), time, Duration.ofSeconds(10),
                        Duration.ofSeconds(3), "Option bid/ask depth is stale")
        );
        when(freshnessEvaluator.computeAbsoluteSkew(time, time)).thenReturn(Duration.ZERO);

        var result = new UnderlyingOptionAligner(freshnessEvaluator, policy, new SimpleMeterRegistry())
                .alignForPricingAndGreeks(underlying, option, null, null, time);

        assertEquals(SynchronizationStatus.REJECTED_STALE_DERIVATIVE, result.status());
    }

    private FreshnessCheckResult fresh(Instant observed, Instant valuation) {
        return new FreshnessCheckResult(
                true,
                observed,
                valuation,
                Duration.between(observed, valuation),
                Duration.ofSeconds(5),
                "fresh"
        );
    }
}
