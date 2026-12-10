package com.marketanalytics.volatility.implied;

import com.marketanalytics.ingestion.shadow.CanonicalObservation;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.iv.ImpliedVolatilityResult;
import com.marketanalytics.pricing.iv.SolverConvergenceStatus;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
import com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;
import static com.marketanalytics.pricing.model.PricingModelType.BLACK_76;
import static org.junit.jupiter.api.Assertions.*;

class PointInTimeSurfaceTest {
    private static final UUID ID = new UUID(0, 1);
    private static final Instant NOW = Instant.parse("2026-01-05T04:00:00Z");
    private static final Instant EXPIRY = NOW.plusSeconds(7 * 86400);
    private final PointInTimeSurface builder = new PointInTimeSurface();

    @Test
    void flatSmileInterpolatesTotalVarianceWithoutExtrapolation() {
        var front = builder.build(cut(EXPIRY), slice(7, .20), 1e-9);
        var back = builder.build(cut(NOW.plusSeconds(14 * 86400)), slice(14, .24), 1e-9);
        assertTrue(front.flags().isEmpty(), front.flags().toString());
        assertEquals(.20, front.atm().volatility(), 1e-12);
        assertEquals(PointInTimeSurface.Origin.INTERPOLATED, front.atm().origin());
        double t = 10.5 / 365;
        assertEquals((.20*.20*7 + .24*.24*14) / (2*365),
                builder.between(front, back, t, 0, 1e-12).value().variance(), 1e-12);
        double exactStrike = Math.log1p(.02);
        assertEquals(PointInTimeSurface.Origin.MARKET_CALIBRATED,
                builder.between(front, back, front.years(), exactStrike, 1e-12).value().origin());
        assertEquals(PointInTimeSurface.Origin.INTERPOLATED,
                builder.between(front, back, front.years(), Math.nextDown(exactStrike), 1e-12).value().origin());
        assertNull(builder.between(front, back, t, .8, 1e-12).value());
        var reversed = builder.build(back.cut(), slice(14, .10), 1e-9);
        assertTrue(builder.between(front, reversed, t, 0, 1e-12).flags().contains(PointInTimeSurface.Flag.CALENDAR));
    }

    @Test
    void priceDiagnosticsRetainEvidenceAndRejectConflictingStrikes() {
        var bad = new ArrayList<>(slice(7, .20));
        bad.set(4, result(7, 102, true, .20, 25.0));
        var slice = builder.build(cut(EXPIRY), bad, 1e-9);
        assertTrue(slice.flags().contains(PointInTimeSurface.Flag.STRIKE_MONOTONICITY));
        assertTrue(slice.flags().contains(PointInTimeSurface.Flag.PARITY));
        assertNull(slice.atm());
        assertFalse(slice.observations().isEmpty());
        var back = builder.build(cut(NOW.plusSeconds(14 * 86400)), slice(14, .24), 1e-9);
        assertNull(builder.between(slice, back, 10.5 / 365, 0, 1e-12).value());
        bad.add(result(7, 102, true, .20, 15.0));
        assertTrue(builder.build(cut(EXPIRY), bad, 1e-9).flags().contains(PointInTimeSurface.Flag.CONFLICTING_STRIKE));
    }

    @Test
    void synchronizedBidAskProduceAnIndependentParityForwardBand() {
        var call = book(result(7, 102, true, .20, null), "3", "4");
        var put = book(result(7, 102, false, .20, null), "5", "7");
        var band = com.marketanalytics.futures.basis.ParityForwardCalculator.calculate(
                call, put, NOW, java.time.Duration.ZERO);
        double carry = Math.exp(.03 * 7 / 365);
        assertEquals(102 - 4 * carry, band.lower(), 1e-12);
        assertEquals(102 - carry, band.upper(), 1e-12);
        assertNull(com.marketanalytics.futures.basis.ParityForwardCalculator.calculate(
                call, put, NOW.minusSeconds(1), java.time.Duration.ZERO));
    }

    private static AlignedOptionValuation.Result book(AlignedOptionValuation.Result result, String bid, String ask) {
        var unavailable = new ImpliedVolatilityResult(null, SolverConvergenceStatus.UNAVAILABLE, 0, null);
        return new AlignedOptionValuation.Result(result.inputQuality(), result.formulaVersion(), result.valuationTime(),
                result.knowledgeCut(), result.option(), result.context(), result.terms(), result.input(), Map.of(
                        PremiumSource.BID, new AlignedOptionValuation.Calibration(new BigDecimal(bid), unavailable, null),
                        PremiumSource.ASK, new AlignedOptionValuation.Calibration(new BigDecimal(ask), unavailable, null)),
                null, null);
    }

    @Test
    void exactCohortHistoryExcludesFutureKnowledgeAndHandlesFlatTies() {
        var current = PointInTimeIvHistory.observations(result(7, 98, false, .20, null)).getFirst();
        var early = NOW.minusSeconds(20);
        var laterKnown = NOW.plusSeconds(1);
        var p1 = new PointInTimeIvHistory.Sample(current.cohort(), new UUID(1, 1), early, early, 98,
                current.timeToExpiry(), current.inversion());
        var p2 = new PointInTimeIvHistory.Sample(current.cohort(), new UUID(1, 2), early, early, 98,
                current.timeToExpiry(), current.inversion());
        var future = new PointInTimeIvHistory.Sample(current.cohort(), new UUID(1, 3), early, laterKnown, 98,
                current.timeToExpiry(), current.inversion());
        var value = PointInTimeIvHistory.compare(current, List.of(p1, p2, p2, future, current), early, NOW, 2);
        assertEquals(2, value.samples());
        assertNull(value.rank());
        assertEquals(.5, value.percentile());
    }

    @Test
    void aLaterKnowledgeCutCannotBeRelabeledAsAnEarlierSurfaceOrIvSample() {
        var base = result(7, 98, false, .20, null);
        var revisedCut = new AlignedOptionValuation.Result(base.inputQuality(), base.formulaVersion(),
                base.valuationTime(), NOW.plusSeconds(10), base.option(), base.context(), base.terms(),
                base.input(), base.calibrations(), null, null);
        var earlierSlice = builder.build(cut(EXPIRY), List.of(revisedCut), 1e-9);
        assertTrue(earlierSlice.observations().isEmpty());
        assertTrue(earlierSlice.flags().contains(PointInTimeSurface.Flag.INELIGIBLE_INPUT));
        assertEquals(NOW.plusSeconds(10), PointInTimeIvHistory.observations(revisedCut).getFirst().knownAt());
    }

    @Test
    void repeatedQuoteRevaluationsRemainDistinctButContributeOneHistoricalSample() {
        var current = PointInTimeIvHistory.observations(result(7, 98, false, .20, null)).getFirst();
        var at = NOW.minusSeconds(20);
        UUID source = new UUID(1, 1);
        var earlier = new PointInTimeIvHistory.Sample(current.cohort(), source, new UUID(2, 1), at, at, at,
                98, current.timeToExpiry(), current.inversion());
        var revaluation = new PointInTimeIvHistory.Sample(current.cohort(), source, new UUID(2, 2), at,
                at.plusSeconds(1), at.plusSeconds(1), 98, current.timeToExpiry(), current.inversion());
        var other = new PointInTimeIvHistory.Sample(current.cohort(), new UUID(1, 2), at, at,
                98, current.timeToExpiry(), current.inversion());
        var result = PointInTimeIvHistory.compare(current, List.of(revaluation, other, earlier, earlier), at, NOW, 2);
        assertEquals(PointInTimeIvHistory.Status.AVAILABLE, result.status());
        assertEquals(2, result.samples());
    }

    private static PointInTimeSurface.Cut cut(Instant expiry) {
        return new PointInTimeSurface.Cut(ID, NOW, NOW, "g", expiry, BLACK_76, PremiumSource.MID);
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "s2.batch3.benchmark", matches = "true")
    void measureSlicesAtTwoStrikeCounts() {
        for (int width : new int[]{5, 50}) {
            var rows = new ArrayList<AlignedOptionValuation.Result>();
            for (int k = 100 - width; k < 100 + width; k++) {
                rows.add(result(7, k, true, .20, null));
                rows.add(result(7, k, false, .20, null));
            }
            var cut = cut(EXPIRY);
            com.marketanalytics.volatility.Batch3Benchmark.run("surface-" + 2 * width + "-strikes",
                    () -> builder.build(cut, rows, 1e-9));
        }
    }

    private static List<AlignedOptionValuation.Result> slice(int days, double vol) {
        var list = new ArrayList<AlignedOptionValuation.Result>();
        for (int strike : new int[]{95, 98, 102, 106}) {
            list.add(result(days, strike, true, vol, null));
            list.add(result(days, strike, false, vol, null));
        }
        return list;
    }

    private static AlignedOptionValuation.Result result(int days, int strike, boolean call, double vol, Double override) {
        Instant expiry = NOW.plusSeconds(days * 86400L);
        LocalDate date = expiry.atZone(java.time.ZoneOffset.UTC).toLocalDate();
        var optionId = new UUID(days, strike * 2 + (call ? 1 : 0));
        var option = observation(optionId, Product.OPTION, date, strike, call);
        var future = observation(new UUID(days, 1), Product.FUTURE, date, 0, false);
        var input = new BlackScholesFormula.Input(BLACK_76, call, 100, strike, days / 365., .03, 0);
        var priced = BlackScholesFormula.prepare(input).evaluate(vol);
        double premium = override == null ? priced.price() : override;
        var calibration = new AlignedOptionValuation.Calibration(BigDecimal.valueOf(premium),
                new ImpliedVolatilityResult(vol, SolverConvergenceStatus.CONVERGED, 5, 0.0), priced);
        return new AlignedOptionValuation.Result(Reason.ACCEPTED, BlackScholesFormula.VERSION, NOW, NOW, option, future,
                new AlignedOptionValuation.Terms(optionId, "spec", "g", expiry, NOW, .03, 0, "rate", "yield"),
                input, Map.of(PremiumSource.MID, calibration), null, null);
    }

    private static CanonicalObservation observation(UUID id, Product product, LocalDate expiry, int strike, boolean call) {
        return new CanonicalObservation(1, id, null,
                new Binding(id, ID, "test", 1, "NSE", "test", "test", product, expiry,
                        BigDecimal.valueOf(strike), call ? Side.CE : Side.PE, null, 1, "spec"),
                new Clocks(NOW, NOW, NOW, null, NOW, NOW, NOW, NOW, NOW, NOW, TimestampSource.EXCHANGE_WIRE),
                new Quality(true, Reason.ACCEPTED, false, "g", false), null);
    }
}
