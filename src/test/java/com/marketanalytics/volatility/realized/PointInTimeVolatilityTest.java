package com.marketanalytics.volatility.realized;

import com.marketanalytics.ingestion.shadow.CanonicalObservation;
import com.marketanalytics.volatility.realized.PointInTimeVolatility.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;
import static org.junit.jupiter.api.Assertions.*;

class PointInTimeVolatilityTest {
    static final Instant START = Instant.parse("2026-01-05T04:00:00Z");
    static final UUID ID = new UUID(0, 1);
    private final PointInTimeVolatility service = new PointInTimeVolatility();

    @Test
    void allFiveDailyEstimatorsAgreeWithIndependentOracle() {
        var rows = List.of(
                daily(0, 100, 105, 98, 102),
                daily(1, 104, 108, 101, 107),
                daily(2, 106, 109, 100, 101),
                daily(3, 103, 107, 102, 106));
        var result = service.calculate(request(rows, Basis.SUCCESSIVE_TRADING_SESSIONS, START.plusSeconds(5*86400)), rows);
        assertEquals(Status.COMPLETE, result.status());
        assertEquals(3, result.returns());
        assertEquals(.969639795503, result.closeToClose().annualVolatility(), 1e-10);
        assertEquals(.656492370989, result.parkinson().annualVolatility(), 1e-10);
        assertEquals(.700974606795, result.garmanKlass().annualVolatility(), 1e-10);
        assertEquals(.696626074787, result.rogersSatchell().annualVolatility(), 1e-10);
        assertEquals(.730908854968, result.yangZhang().annualVolatility(), 1e-10);
    }

    @Test
    void completeFlatWindowIsZeroAndGapsAndFutureCorrectionsAreVisible() {
        var rows = List.of(intraday(0, 100), intraday(1, 100), intraday(2, 100));
        var prior = request(rows, Basis.ADJACENT_INTRADAY, START.plusSeconds(200));
        var original = service.calculate(prior, rows);
        assertEquals(0, original.closeToClose().annualVolatility());
        assertEquals(0, original.intradayRealizedVariance());
        assertEquals(0, original.garmanKlass().annualVolatility());
        assertNull(original.yangZhang());
        assertEquals(Status.MISSING_COVERAGE, service.calculate(prior, rows.subList(1, 3)).status());
        var old = (Candle)rows.get(1).body();
        var replacement = new Candle(old.bucketStartTime(), old.bucketEndTime(), old.timeFrame(),
                BigDecimal.valueOf(100), BigDecimal.valueOf(104), BigDecimal.valueOf(100), BigDecimal.valueOf(104),
                1, null, 4, true, false, START.plusSeconds(250));
        var corrected = observation(new Correction(new UUID(0, 90), 2, START.plusSeconds(250),
                "fixture", old, replacement), old.bucketEndTime(), START.plusSeconds(251), 20);
        var both = new ArrayList<>(rows);
        both.add(corrected);
        assertEquals(original, service.calculate(prior, both));
        var later = request(rows, Basis.ADJACENT_INTRADAY, START.plusSeconds(300));
        var revised = service.calculate(later, both);
        assertEquals(2 * Math.pow(Math.log(1.04), 2), revised.intradayRealizedVariance(), 1e-13);
        Collections.reverse(both);
        assertEquals(revised, service.calculate(later, both));
    }

    @Test
    void shortSessionBucketKeepsUnannualizedVarianceWithoutAnnualizingMixedPeriods() {
        var rows = List.of(intraday(0, 100), intraday(1, 100),
                bar(2, START.plusSeconds(120), START.plusSeconds(155), "ONE_MINUTE", 100, 102, 100, 102));
        var result = service.calculate(request(rows, Basis.ADJACENT_INTRADAY, START.plusSeconds(200)), rows);
        assertEquals(Status.INCOMPATIBLE_PERIODS, result.status());
        assertNull(result.closeToClose());
        assertNull(result.parkinson());
        assertEquals(Math.pow(Math.log(1.02), 2), result.intradayRealizedVariance(), 1e-17);
        var malformed = List.of(bar(0, START, START.plusSeconds(30), "ONE_MINUTE", 100, 100, 100, 100),
                bar(1, START.plusSeconds(30), START.plusSeconds(90), "ONE_MINUTE", 100, 100, 100, 100));
        assertThrows(IllegalArgumentException.class,
                () -> request(malformed, Basis.ADJACENT_INTRADAY, START.plusSeconds(100)));
    }

    @Test
    void equalSequenceCorrectionsWithDifferentLineageAreConflicts() {
        var rows = List.of(intraday(0, 100), intraday(1, 100), intraday(2, 100));
        var cut = request(rows, Basis.ADJACENT_INTRADAY, START.plusSeconds(300));
        var original = (Candle) rows.get(1).body();
        var at = START.plusSeconds(250);
        var first = observation(new Correction(new UUID(0, 11), 2, at, "fixture", original, original),
                original.bucketEndTime(), at, 30);
        var replay = observation(first.body(), original.bucketEndTime(), at, 31);
        var second = observation(new Correction(new UUID(0, 12), 2, at, "fixture", original, original),
                original.bucketEndTime(), at, 32);
        var input = new ArrayList<>(rows);
        input.addAll(List.of(first, replay));
        assertEquals(Status.COMPLETE, service.calculate(cut, input).status());
        input.add(second);
        assertEquals(Status.CONFLICTING_REVISIONS, service.calculate(cut, input).status());
        Collections.reverse(input);
        assertEquals(Status.CONFLICTING_REVISIONS, service.calculate(cut, input).status());
    }

    static Request request(List<CanonicalObservation> bars, Basis basis, Instant known) {
        var expected = new ArrayList<Slot>();
        for (var bar : bars) {
            var value = (Candle)bar.body();
            expected.add(new Slot(value.bucketStartTime(), value.bucketEndTime(),
                    basis == Basis.ADJACENT_INTRADAY ? "session" : "session-" + expected.size()));
        }
        return new Request(ID, "fixture", "generation", "revision", "window", ((Candle)bars.getFirst().body()).timeFrame(),
                basis, expected.getLast().end(), known, 252, expected);
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "s2.batch3.benchmark", matches = "true")
    void measureBoundedWindow() {
        var rows = java.util.stream.IntStream.range(0, 60).mapToObj(i ->
                bar(i, START.plusSeconds(60L*i), START.plusSeconds(60L*(i+1)), "ONE_MINUTE",
                        100, 105 + i % 3, 98, 102 + i % 4)).toList();
        var cut = request(rows, Basis.ADJACENT_INTRADAY, START.plusSeconds(3600));
        com.marketanalytics.volatility.Batch3Benchmark.run("realized-60", () -> service.calculate(cut, rows));
    }

    private static CanonicalObservation intraday(int index, int price) {
        Instant start = START.plusSeconds(index * 60L);
        return bar(index, start, start.plusSeconds(60), "ONE_MINUTE", price, price, price, price);
    }

    private static CanonicalObservation daily(int index, int o, int h, int l, int c) {
        Instant start = START.plusSeconds(index * 86400L);
        return bar(index, start, start.plusSeconds(22500), "ONE_DAY", o, h, l, c);
    }

    private static CanonicalObservation bar(int i, Instant start, Instant end, String frame, int o, int h, int l, int c) {
        var body = new Candle(start, end, frame, BigDecimal.valueOf(o), BigDecimal.valueOf(h), BigDecimal.valueOf(l),
                BigDecimal.valueOf(c), 12, null, 5, true, false, end);
        return observation(body, end, end, i);
    }

    private static CanonicalObservation observation(Body body, Instant market, Instant known, int i) {
        return new CanonicalObservation(1, new UUID(0, i + 20), null,
                new Binding(ID, ID, "fixture", 100, "NSE", "fixture", "INDEX", Product.SPOT, null, null, null, null, null, "v"),
                new Clocks(market, null, null, null, null, known, known, known, known, known, TimestampSource.MISSING),
                new Quality(true, Reason.ACCEPTED, false, "generation", false), body);
    }
}
