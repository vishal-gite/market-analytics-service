package com.marketanalytics.optionchain.pcr;

import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.LegMetrics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class OiPcrCalculatorTest {

    private final OiPcrCalculator calculator = new OiPcrCalculator();

    @Test
    void calculatesOverallMoneynessAndPositiveOiChangeRatios() {
        List<StrikeAnalytics> strikes = List.of(
                strike(true, MoneynessBucket.ATM, MoneynessBucket.ATM,
                        leg(100L, 10L, 5L, 8L), leg(50L, 20L, 15L, 12L)),
                strike(false, MoneynessBucket.OTM, MoneynessBucket.ITM,
                        leg(200L, -3L, 2L, 0L), leg(100L, 30L, 10L, 5L)),
                strike(false, MoneynessBucket.ITM, MoneynessBucket.OTM,
                        leg(100L, 5L, null, 4L), leg(200L, -1L, 6L, 4L))
        );

        OiPcrCalculator.OiPcrMetrics result = calculator.calculate(strikes);

        assertAll(
                () -> assertEquals(0.875, result.overallOiPcr(), 1e-12),
                () -> assertEquals(0.5, result.nearAtmOiPcr(), 1e-12),
                () -> assertEquals(1.0, result.otmOiPcr(), 1e-12),
                () -> assertEquals(1.0, result.itmOiPcr(), 1e-12),
                () -> assertEquals(50.0 / 15.0, result.oiChangeRatioRecent(), 1e-12),
                () -> assertEquals(31.0 / 7.0, result.oiChangeRatio15m(), 1e-12),
                () -> assertEquals(21.0 / 12.0, result.oiChangeRatio30m(), 1e-12)
        );
    }

    @Test
    void returnsNullRatiosForEmptyDataInvalidLegsAndZeroCallOi() {
        assertNull(calculator.calculate(null).overallOiPcr());
        assertNull(calculator.calculate(List.of()).oiChangeRatioRecent());

        OiPcrCalculator.OiPcrMetrics result = calculator.calculate(List.of(
                strike(true, MoneynessBucket.ATM, MoneynessBucket.ATM,
                        leg(-1L, 10L, 10L, 10L), leg(null, 10L, 10L, 10L)),
                strike(false, MoneynessBucket.OTM, MoneynessBucket.ITM,
                        leg(0L, 0L, 0L, 0L), leg(0L, 0L, 0L, 0L))
        ));

        assertAll(
                () -> assertNull(result.overallOiPcr()),
                () -> assertNull(result.nearAtmOiPcr()),
                () -> assertNull(result.oiChangeRatioRecent()),
                () -> assertNull(calculator.computeSingleStrikeOiPcr(10L, 0L)),
                () -> assertNull(calculator.computeSingleStrikeOiPcr(-1L, 10L)),
                () -> assertEquals(0.0, calculator.computeSingleStrikeOiPcr(0L, 10L), 0.0)
        );
    }

    private static StrikeAnalytics strike(
            boolean nearAtm,
            MoneynessBucket callBucket,
            MoneynessBucket putBucket,
            LegMetrics call,
            LegMetrics put
    ) {
        return new StrikeAnalytics(
                new BigDecimal("100"),
                1.0,
                0.0,
                nearAtm,
                nearAtm,
                callBucket,
                putBucket,
                true,
                true,
                true,
                true,
                call,
                put,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                Instant.parse("2026-11-10T09:30:00Z")
        );
    }

    private static LegMetrics leg(Long oi, Long recentChange, Long change15m, Long change30m) {
        return new LegMetrics(
                null, null, null,
                true, true, true,
                null, null, null, null, null,
                null, null,
                oi, recentChange, change15m, change30m, null,
                StrikeAnalytics.OiBuildUpClassification.INSUFFICIENT_DATA,
                null, null, null, null
        );
    }
}
