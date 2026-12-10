package com.marketanalytics.pricing.service;

import com.marketanalytics.ingestion.shadow.ShardHistory;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.volatility.implied.PointInTimeIvHistory;
import com.marketanalytics.volatility.implied.PointInTimeSurface;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;
import com.marketanalytics.ingestion.shadow.CanonicalObservation;
import static com.marketanalytics.pricing.model.PricingModelType.*;
import static org.junit.jupiter.api.Assertions.*;

class AlignedOptionValuationTest {
    private static final Instant AT = Instant.parse("2026-12-10T04:00:00Z");
    private static final Instant EXPIRY = AT.plus(Duration.ofDays(7));
    private static final UUID SPOT = UUID.fromString("00000000-0000-4000-8000-000000000001");
    private static final UUID OPTION = UUID.fromString("00000000-0000-4000-8000-000000000002");
    private final AlignedOptionValuation service = new AlignedOptionValuation(
            new BrentImpliedVolatilitySolver(100, 1e-8, 0, 5));
    private final AlignedOptionValuation.Terms terms = new AlignedOptionValuation.Terms(
            OPTION, "spec", "reference", EXPIRY, AT.minusSeconds(1), .065, 0, "rate", "yield");
    private final AlignedOptionValuation.Policy policy = new AlignedOptionValuation.Policy(
            Duration.ofSeconds(3), Duration.ofSeconds(5), Duration.ofSeconds(1), Duration.ofSeconds(5),
            new BigDecimal("2"), true, false);

    @Test
    void midpointNeedsNoTradeAndLockedPremiumReusesTheInversion() {
        var option = observation(true, AT, null, "150", "150");
        var spot = observation(false, AT, "26000", null, null);
        var result = calculate(option, spot, terms);
        assertEquals(Reason.ACCEPTED, result.inputQuality());
        var mid = result.calibrations().get(AlignedOptionValuation.PremiumSource.MID);
        assertSame(mid, result.calibrations().get(AlignedOptionValuation.PremiumSource.BID));
        assertSame(mid, result.calibrations().get(AlignedOptionValuation.PremiumSource.ASK));
        assertEquals(.0927728312, mid.inversion().impliedVolatility(), 1e-8);
        assertEquals(150, mid.marketCalibratedReprice().price(), 1e-6);
        assertNull(result.independentValuation());
        assertEquals(result, calculate(option, spot, terms));
    }

    @Test
    void refusesSameDayWrongExpiryAndFutureIndependentVolatility() {
        var option = observation(true, AT, "150", "149", "151");
        var spot = observation(false, AT, "26000", null, null);
        var wrong = new AlignedOptionValuation.Terms(OPTION, "spec", "reference", EXPIRY.plusSeconds(1800),
                AT, .065, 0, "rate", "yield");
        assertEquals(Reason.MISSING_REFERENCE, calculate(option, spot, wrong).inputQuality());
        var future = new AlignedOptionValuation.Volatility(.15, "estimate",
                AlignedOptionValuation.ValuationKind.INDEPENDENT_MODEL_VALUATION, SPOT, AT, AT.plusSeconds(1),
                AT.minusSeconds(60), "realized", "v1", "dataset", AlignedOptionValuation.VolatilityOrigin.ESTIMATED);
        assertEquals(Reason.MISSING_REFERENCE, service.calculate(new ShardHistory(List.of(option)), OPTION,
                new ShardHistory(List.of(spot)), SPOT, BLACK_SCHOLES_MERTON, AT, AT, terms, policy, future).inputQuality());
    }

    @Test
    void staleAndCrossedInputsNeverProduceMarketCalibratedAnalytics() {
        var option = observation(true, AT, "150", "151", "149");
        var fresh = observation(false, AT, "26000", null, null);
        var stale = observation(false, AT.minusSeconds(6), "26000", null, null);
        assertTrue(calculate(option, fresh, terms).calibrations().isEmpty());
        assertEquals(Reason.STALE_INPUT, calculate(option, stale, terms).inputQuality());
        assertEquals(Reason.MISSING_REFERENCE, calculate(option, fresh, null).inputQuality());
        assertEquals(Reason.INVALID_MARKET_VALUE, service.calculate(new ShardHistory(List.of(option)), OPTION,
                new ShardHistory(List.of(fresh)), SPOT, BLACK_76, AT, AT, terms, policy, null).inputQuality());
    }

    @Test
    void black76RequiresTheExactFutureMaturityAndRetainsTheKnowledgeCut() {
        var option = observation(true, AT, null, "150", "150");
        var spot = observation(false, AT, "26000", null, null);
        var binding = new Binding(SPOT, SPOT, "fixture", 1, "NSE", "fixture", "future", Product.FUTURE,
                option.instrument().expiry(), null, null, null, null, "future-spec");
        var clocks = new Clocks(AT, AT, AT, null, AT, AT, AT, AT, AT, AT, TimestampSource.EXCHANGE_WIRE);
        for (var expiry : new Instant[]{null, EXPIRY.plusSeconds(900), EXPIRY}) {
            var future = new CanonicalObservation(1, SPOT, spot.source(), binding, clocks,
                    new Quality(true, Reason.ACCEPTED, false, "reference", true, expiry), spot.body());
            var result = service.calculate(new ShardHistory(List.of(option)), OPTION, new ShardHistory(List.of(future)),
                    SPOT, BLACK_76, AT, AT.plusSeconds(60), terms, policy, null);
            assertEquals(expiry == null ? Reason.MISSING_REFERENCE : expiry.equals(EXPIRY)
                    ? Reason.ACCEPTED : Reason.IDENTITY_CONFLICT, result.inputQuality());
            assertEquals(AT.plusSeconds(60), result.knowledgeCut());
        }
    }

    @Test
    void alignedMidPremiumFlowsToHistoryAndAnObservedSurfaceNode() {
        var result = calculate(observation(true, AT, null, "150", "150"),
                observation(false, AT, "26000", null, null), terms);
        var source = AlignedOptionValuation.PremiumSource.MID;
        var cut = new PointInTimeSurface.Cut(SPOT, AT, AT, "reference", EXPIRY, BLACK_SCHOLES_MERTON, source);
        // The BSM forward is above the listed strike, so this call survives in the observed legs, outside the OTM smile.
        var surface = new PointInTimeSurface().build(cut, List.of(result), 1e-8);
        assertEquals(1, surface.observations().size());
        var node = surface.observations().getFirst();
        assertEquals(OPTION, node.contract());
        assertEquals(AT, node.availableAt());
        assertEquals(150, node.premium());
        assertEquals(.09277283119779146, node.iv(), 1e-8);
        assertNull(surface.atm());
        var sample = PointInTimeIvHistory.observations(result).stream()
                .filter(candidate -> candidate.cohort().premiumSource() == source).findFirst().orElseThrow();
        assertTrue(sample.eligible());
        assertEquals(node.inversion(), sample.inversion());
    }

    private AlignedOptionValuation.Result calculate(CanonicalObservation option, CanonicalObservation spot,
                                                     AlignedOptionValuation.Terms modelTerms) {
        return service.calculate(new ShardHistory(List.of(option)), OPTION, new ShardHistory(List.of(spot)),
                SPOT, BLACK_SCHOLES_MERTON, AT, AT, modelTerms, policy, null);
    }

    private static CanonicalObservation observation(boolean option, Instant market, String price,
                                                     String bid, String ask) {
        var id = option ? OPTION : SPOT;
        var instrument = new Binding(id, SPOT, "fixture", option ? 2 : 1, "NSE", "fixture", "fixture",
                option ? Product.OPTION : Product.SPOT, option ? LocalDate.parse("2026-12-17") : null,
                option ? BigDecimal.valueOf(26000) : null, option ? Side.CE : null, new BigDecimal("0.05"), null, "spec");
        var source = new Source("fixture", 0, option ? 2 : 1, id.toString(), id, "QUOTE", 1,
                option ? 2 : 1, null, null, null);
        var clocks = new Clocks(market, market, null, null, market, market, market, market, market, market,
                TimestampSource.EXCHANGE_WIRE);
        var depth = bid == null ? null : new Depth(List.of(new Level(new BigDecimal(bid), 1, 1)),
                List.of(new Level(new BigDecimal(ask), 1, 1)));
        return new CanonicalObservation(1, id, source, instrument, clocks,
                new Quality(true, Reason.ACCEPTED, false, "reference", true, option ? EXPIRY : null),
                new Quote(price == null ? null : new BigDecimal(price), null, null, null, null, null, null, depth, null, null));
    }
}
