package com.marketanalytics.synchronization.aligner;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator.FreshnessCheckResult;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationFlag;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import static com.marketanalytics.marketstate.model.InstrumentQuoteState.MarketTimestampSource;
import static com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TimestampDomainAlignmentTest {

    @Test
    void comparesExchangeTimestampsWhenBothAreReliable() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(400), base.plusSeconds(5),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.SYNCHRONIZED_VALID, result.status());
        assertEquals(Duration.ofMillis(400), result.measuredSkew());
        assertEquals(base.plusMillis(400), result.snapshot().marketAsOfTimestamp());
        assertFalse(result.flags().contains(SynchronizationFlag.TIMESTAMP_SOURCE_FALLBACK));
    }

    @Test
    void comparesIngressTimestampsWhenBothExchangeTimesAreUnavailable() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(null, null, base.plusSeconds(2),
                MarketTimestampSource.MISSING, MarketTimestampSource.MISSING);
        fixture.setIngressTimes(base, base.plusMillis(400));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.SYNCHRONIZED_VALID, result.status());
        assertEquals(Duration.ofMillis(400), result.measuredSkew());
        assertTrue(result.flags().contains(SynchronizationFlag.TIMESTAMP_SOURCE_FALLBACK));
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.missing_timestamp")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void fallsBackToComparableIngressTimesAndFlagsMixedTimestampDomains() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(null, base.plusMillis(1_500), base.plusSeconds(2),
                MarketTimestampSource.MISSING, MarketTimestampSource.EXCHANGE_WIRE);
        fixture.setIngressTimes(base, base.plusMillis(300));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.SYNCHRONIZED_VALID, result.status());
        assertEquals(Duration.ofMillis(300), result.measuredSkew());
        assertEquals(base.plusMillis(300), result.snapshot().marketAsOfTimestamp());
        assertTrue(result.flags().contains(SynchronizationFlag.TIMESTAMP_DOMAIN_MISMATCH));
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.timestamp_domain_mismatch")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void rejectsGenuineExchangeTimestampSkewAboveConfiguredLimit() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(1_001), base.plusSeconds(2),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_EXCESSIVE_SKEW, result.status());
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.genuine_timestamp_skew")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void keepsStaleSpotRejectedWhenOptionIsFresh() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(100), base.plusSeconds(2),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);
        fixture.staleSpot(base.minusSeconds(6));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_STALE_UNDERLYING, result.status());
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.stale_spot")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void keepsStaleOptionRejectedWhenSpotIsFresh() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(100), base.plusSeconds(2),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);
        fixture.staleOption(base.minusSeconds(6));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_STALE_DERIVATIVE, result.status());
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.stale_option")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void keepsStaleOptionDepthRejected() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(100), base.plusSeconds(2),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);
        fixture.staleDepth(base.minusSeconds(4));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_STALE_DERIVATIVE, result.status());
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.stale_depth")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void rejectsFutureTimestampAndRecordsItSeparately() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(100), base.minusMillis(100),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);
        fixture.futureSpot(base.plusMillis(100));

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_STALE_UNDERLYING, result.status());
        assertEquals(1.0, fixture.registry.get("analytics.synchronization.future_timestamp")
                .tag("underlying", "NIFTY").counter().count());
    }

    @Test
    void rejectsExchangeSourceMetadataWithoutTimestampValue() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(null, base, base.plusSeconds(1),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_MISSING_INPUTS, result.status());
        assertTrue(result.flags().contains(SynchronizationFlag.MISSING_TIMESTAMP));
    }

    @Test
    void rejectsFallbackComparisonWhenIngressTimestampIsMissing() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(null, null, base.plusSeconds(1),
                MarketTimestampSource.INGRESS_FALLBACK, MarketTimestampSource.INGRESS_FALLBACK);
        fixture.setIngressTimes(null, base);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_MISSING_INPUTS, result.status());
        assertTrue(result.flags().contains(SynchronizationFlag.MISSING_TIMESTAMP));
    }

    @Test
    void doesNotCompareEventTimeWithExchangeTimeAsIfBothWereIngressTimes() {
        Instant base = Instant.parse("2026-11-12T09:30:00Z");
        Fixture fixture = fixture(base, base.plusMillis(100), base.plusSeconds(2),
                MarketTimestampSource.EVENT_TIME, MarketTimestampSource.EXCHANGE_WIRE);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.REJECTED_MISSING_INPUTS, result.status());
        assertTrue(result.flags().contains(SynchronizationFlag.TIMESTAMP_DOMAIN_UNCOMPARABLE));
    }

    @Test
    void acceptsComparableExchangeTimesAcrossTradingSessionDateBoundary() {
        Instant spot = Instant.parse("2026-11-12T18:29:59.800Z");
        Instant option = Instant.parse("2026-11-12T18:30:00.200Z");
        Fixture fixture = fixture(spot, option, option.plusSeconds(1),
                MarketTimestampSource.EXCHANGE_WIRE, MarketTimestampSource.EXCHANGE_WIRE);

        var result = fixture.align();

        assertEquals(SynchronizationStatus.SYNCHRONIZED_VALID, result.status());
        assertEquals(Duration.ofMillis(400), result.measuredSkew());
    }

    private Fixture fixture(
            Instant spotExchange,
            Instant optionExchange,
            Instant valuation,
            MarketTimestampSource spotSource,
            MarketTimestampSource optionSource
    ) {
        DataFreshnessEvaluator evaluator = mock(DataFreshnessEvaluator.class);
        StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        UnderlyingMarketState underlying = mock(UnderlyingMarketState.class);
        OptionMarketState option = mock(OptionMarketState.class);
        Instant spotEvent = spotExchange != null ? spotExchange : valuation.minusSeconds(1);
        Instant optionEvent = optionExchange != null ? optionExchange : valuation.minusSeconds(1);
        Instant spotIngress = spotExchange != null ? spotExchange : spotEvent;
        Instant optionIngress = optionExchange != null ? optionExchange : optionEvent;
        InstrumentQuoteState spotQuote = quote(spotExchange, spotIngress, spotSource);
        InstrumentQuoteState optionQuote = quote(optionExchange, optionIngress, optionSource);
        LocalDate expiry = LocalDate.of(2026, 11, 26);

        when(policy.getMaxSpotOptionSkew()).thenReturn(Duration.ofMillis(1_000));
        when(policy.getMaxOptionDepthAge()).thenReturn(Duration.ofMillis(3_000));
        when(policy.isRejectStalePricingInputs()).thenReturn(true);
        when(underlying.underlyingSymbol()).thenReturn("NIFTY");
        when(underlying.exchangeTimestamp()).thenReturn(spotEvent);
        when(underlying.ingressTimestamp()).thenReturn(spotIngress);
        when(underlying.quoteState()).thenReturn(spotQuote);
        when(underlying.identity()).thenReturn(InstrumentIdentity.forUnderlying(
                "NSE", "NIFTY", "NIFTY", UUID.randomUUID()));
        when(underlying.spotPrice()).thenReturn(BigDecimal.valueOf(22_000));
        when(option.underlyingSymbol()).thenReturn("NIFTY");
        when(option.expiryDate()).thenReturn(expiry);
        when(option.exchangeTimestamp()).thenReturn(optionEvent);
        when(option.quoteState()).thenReturn(optionQuote);
        when(option.identity()).thenReturn(InstrumentIdentity.forOption(
                "NFO", "NIFTY26NOV22000CE", UUID.randomUUID(), "NIFTY", expiry,
                BigDecimal.valueOf(22_000), OptionContractMetadata.OptionType.CE));
        when(option.openInterest()).thenReturn(100L);
        when(evaluator.computeAbsoluteSkew(any(), any())).thenAnswer(invocation -> {
            Instant first = invocation.getArgument(0);
            Instant second = invocation.getArgument(1);
            return Duration.between(first, second).abs();
        });
        when(evaluator.evaluateUnderlyingSpot(underlying, valuation))
                .thenReturn(fresh(spotEvent, valuation));
        when(evaluator.evaluateOptionQuote(option, valuation))
                .thenReturn(fresh(optionEvent, valuation));
        when(evaluator.evaluateOptionDepth(option, valuation))
                .thenReturn(fresh(optionEvent, valuation));
        return new Fixture(evaluator, policy, registry, underlying, option, spotQuote, optionQuote,
                new UnderlyingOptionAligner(evaluator, policy, registry), valuation);
    }

    private InstrumentQuoteState quote(Instant exchange, Instant ingress, MarketTimestampSource source) {
        InstrumentQuoteState quote = mock(InstrumentQuoteState.class);
        when(quote.exchangeTimestamp()).thenReturn(exchange);
        when(quote.ingressTimestamp()).thenReturn(ingress);
        when(quote.timestampSource()).thenReturn(source);
        when(quote.lastValidObservationTimestamp()).thenReturn(exchange != null ? exchange : ingress);
        when(quote.effectiveMarketTimestamp()).thenReturn(exchange != null ? exchange : ingress);
        when(quote.lastPrice()).thenReturn(BigDecimal.ONE);
        when(quote.instrumentIdentity()).thenReturn(InstrumentIdentity.forUnderlying(
                "NSE", "NIFTY", "NIFTY", UUID.randomUUID()));
        when(quote.sourceTickType()).thenReturn(InstrumentQuoteState.SourceTickType.FULL);
        when(quote.quoteQualityStatus()).thenReturn(QuoteQualityStatus.VALID);
        when(quote.hasValidTwoSidedBestQuote()).thenReturn(true);
        when(quote.observationSequence()).thenReturn(1L);
        when(quote.lastProcessedEventId()).thenReturn(UUID.randomUUID());
        return quote;
    }

    private static FreshnessCheckResult fresh(Instant observed, Instant valuation) {
        return new FreshnessCheckResult(true, observed, valuation, Duration.between(observed, valuation),
                Duration.ofSeconds(5), "fresh");
    }

    private static FreshnessCheckResult stale(Instant observed, Instant valuation, Duration age, String reason) {
        return new FreshnessCheckResult(false, observed, valuation, age, Duration.ofSeconds(5), reason);
    }

    private record Fixture(
            DataFreshnessEvaluator evaluator,
            StaleObservationPolicy policy,
            SimpleMeterRegistry registry,
            UnderlyingMarketState underlying,
            OptionMarketState option,
            InstrumentQuoteState spotQuote,
            InstrumentQuoteState optionQuote,
            UnderlyingOptionAligner aligner,
            Instant valuation
    ) {
        private com.marketanalytics.synchronization.model.SynchronizationResult align() {
            return aligner.alignForPricingAndGreeks(underlying, option, null, null, valuation);
        }

        private void setIngressTimes(Instant spotIngress, Instant optionIngress) {
            when(spotQuote.ingressTimestamp()).thenReturn(spotIngress);
            when(optionQuote.ingressTimestamp()).thenReturn(optionIngress);
            when(underlying.ingressTimestamp()).thenReturn(spotIngress);
        }

        private void staleSpot(Instant observed) {
            when(evaluator.evaluateUnderlyingSpot(underlying, valuation))
                    .thenReturn(stale(observed, valuation, Duration.between(observed, valuation), "stale spot"));
        }

        private void staleOption(Instant observed) {
            when(evaluator.evaluateOptionQuote(option, valuation))
                    .thenReturn(stale(observed, valuation, Duration.between(observed, valuation), "stale option"));
        }

        private void staleDepth(Instant observed) {
            when(evaluator.evaluateOptionDepth(option, valuation))
                    .thenReturn(stale(observed, valuation, Duration.between(observed, valuation), "stale depth"));
        }

        private void futureSpot(Instant observed) {
            when(evaluator.evaluateUnderlyingSpot(underlying, valuation))
                    .thenReturn(stale(observed, valuation, Duration.between(observed, valuation), "future spot"));
        }
    }
}
