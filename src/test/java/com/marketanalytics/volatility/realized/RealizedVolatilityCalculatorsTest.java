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
