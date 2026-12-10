package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RealizedVolatilityCalculatorsTest {

    @Test
    void garmanKlassMatchesTheSpecifiedEstimator() {
        List<OhlcBarObservation> bars = List.of(
                bar("1d", LocalDate.of(2026, 1, 5), "100", "104", "99", "103"),
                bar("1d", LocalDate.of(2026, 1, 6), "102", "106", "101", "104")
        );
        double coefficient = 2.0 * Math.log(2.0) - 1.0;
        double first = term(100, 104, 99, 103, coefficient);
        double second = term(102, 106, 101, 104, coefficient);
        double expected = Math.sqrt((first + second) / 2.0 * 252.0);

        assertEquals(expected, new GarmanKlassVolatilityCalculator().calculate(bars, 252.0), 1e-12);
    }

    @Test
    void yangZhangRejectsIntradayBarsButComputesDailyBars() {
        YangZhangVolatilityCalculator calculator = new YangZhangVolatilityCalculator(
                new RogersSatchellVolatilityCalculator()
        );
        List<OhlcBarObservation> dailyBars = List.of(
                bar("1d", LocalDate.of(2026, 1, 5), "100", "102", "99", "101"),
                bar("1d", LocalDate.of(2026, 1, 6), "102", "104", "101", "103"),
                bar("1d", LocalDate.of(2026, 1, 7), "103", "105", "102", "104")
        );
        List<OhlcBarObservation> intradayBars = List.of(
                bar("1m", LocalDate.of(2026, 1, 5), "100", "102", "99", "101"),
                bar("1m", LocalDate.of(2026, 1, 5), "101", "104", "100", "103"),
                bar("1m", LocalDate.of(2026, 1, 5), "103", "105", "102", "104")
        );

        assertNull(calculator.calculate(intradayBars, 252.0));
        assertNotNull(calculator.calculate(dailyBars, 252.0));
    }

    @Test
    void legacyFixedHorizonReturnsRequireCompleteAdjacentMinutes() {
        var service = new RealizedVolatilityService(new LogReturnCalculator(), null, null, null, null, null, null,
                List.of(5), 252, 375, 200);
        var date = LocalDate.of(2026, 1, 5);
        var first = bar("1m", date, "100", "100", "100", "100");
        service.recordCandleBar("NIFTY", first);
        service.recordCandleBar("NIFTY", minuteAfter(first, 2, "104"));
        assertTrue(service.computeHorizonLogReturn("NIFTY", 1).isEmpty());
        service.recordCandleBar("NIFTY", minuteAfter(first, 1, "102"));
        assertEquals(Math.log(1.04), service.computeHorizonLogReturn("NIFTY", 2).orElseThrow(), 1e-16);
    }

    @Test
    void dailyCloseReturnsRequireVerifiedSessionPredecessors() {
        var friday = LocalDate.of(2026, 1, 9);
        var monday = friday.plusDays(3);
        var wednesday = monday.plusDays(2);
        var rows = List.of(bar("1d", friday, "100", "101", "100", "100"),
                bar("1d", monday, "102", "105", "101", "104"),
                bar("1d", wednesday, "100", "103", "99", "102"));
        var calendar = java.util.Map.of(monday, friday, wednesday, monday.plusDays(1));
        var result = new LogReturnCalculator().buildSanitizedSeries(rows, "1d", calendar).returnObservations();
        assertEquals(Math.log(1.04), result.get(1).intradayCloseToCloseReturn(), 1e-15);
        assertEquals(Math.log(1.02), result.get(1).overnightOpenToPrevCloseReturn(), 1e-15);
        assertTrue(Double.isNaN(result.get(2).intradayCloseToCloseReturn()));
        assertNull(result.get(2).overnightOpenToPrevCloseReturn());
    }

    private static OhlcBarObservation minuteAfter(OhlcBarObservation bar, long minutes, String close) {
        var price = new BigDecimal(close);
        return new OhlcBarObservation(bar.instrumentToken(), "1m", bar.bucketStartTime().plusSeconds(60 * minutes),
                bar.bucketEndTime().plusSeconds(60 * minutes), price, price, price, price, 1, true, false);
    }

    private static double term(double open, double high, double low, double close, double coefficient) {
        return 0.5 * Math.pow(Math.log(high / low), 2)
                - coefficient * Math.pow(Math.log(close / open), 2);
    }

    private static OhlcBarObservation bar(
            String timeframe,
            LocalDate date,
            String open,
            String high,
            String low,
            String close
    ) {
        Instant start = date.atTime(LocalTime.of(9, 15))
                .atZone(ZoneId.of("Asia/Kolkata"))
                .toInstant();
        return new OhlcBarObservation(
                1L,
                timeframe,
                start,
                start.plusSeconds(60),
                new BigDecimal(open),
                new BigDecimal(high),
                new BigDecimal(low),
                new BigDecimal(close),
                1000L,
                true,
                false
        );
    }
}
