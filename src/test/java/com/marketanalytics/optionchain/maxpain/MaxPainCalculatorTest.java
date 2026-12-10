package com.marketanalytics.optionchain.maxpain;

import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.LegMetrics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MaxPainCalculatorTest {

    @Test
    void findsTheMinimumAggregateExpirySettlementLiability() {
        MaxPainCalculator calculator = new MaxPainCalculator(new SettlementPayoffCalculator());
        List<StrikeAnalytics> chain = List.of(
                strike("90", 0L, 20L),
                strike("100", 10L, 10L),
                strike("110", 20L, 0L)
        );

        MaxPainResult result = calculator.calculateMaxPain(
                "NIFTY",
                LocalDate.of(2026, 12, 31),
                new BigDecimal("103"),
                75,
                chain,
                Instant.parse("2026-11-10T09:30:00Z")
        );

        assertTrue(result.valid());
        assertEquals(0, new BigDecimal("100").compareTo(result.maxPainStrike()));
        assertEquals(0, new BigDecimal("0.00").compareTo(result.minimumTotalPayoff()));
        assertEquals(3, result.evaluatedValidOiStrikesCount());
    }

    private static StrikeAnalytics strike(String strike, long callOi, long putOi) {
        BigDecimal price = new BigDecimal(strike);
        return new StrikeAnalytics(
                price,
                0.0,
                0.0,
                false,
                false,
                MoneynessBucket.ATM,
                MoneynessBucket.ATM,
                true,
                true,
                true,
                true,
                leg(callOi),
                leg(putOi),
                null,
                null,
                callOi + putOi,
                null,
                null,
                null,
                null,
                null,
                Instant.parse("2026-11-10T09:30:00Z")
        );
    }

    private static LegMetrics leg(long oi) {
        return new LegMetrics(
                null,
                null,
                null,
                true,
                true,
                true,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                oi,
                null,
                null,
                null,
                null,
                StrikeAnalytics.OiBuildUpClassification.INSUFFICIENT_DATA,
                null,
                null,
                null,
                null
        );
    }
}
