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

class VolumePcrCalculatorTest {

    private final VolumePcrCalculator calculator = new VolumePcrCalculator();

    @Test
    void calculatesCumulativeMoneynessAndIntervalVolumeRatios() {
        List<StrikeAnalytics> strikes = List.of(
                strike(true, MoneynessBucket.ATM, MoneynessBucket.ATM,
                        leg(100L, 10L), leg(50L, 20L)),
                strike(false, MoneynessBucket.OTM, MoneynessBucket.ITM,
                        leg(200L, -3L), leg(100L, 10L)),
                strike(false, MoneynessBucket.ITM, MoneynessBucket.OTM,
                        leg(100L, 5L), leg(200L, 6L))
        );

        VolumePcrCalculator.VolumePcrMetrics result = calculator.calculate(strikes);

        assertAll(
                () -> assertEquals(0.875, result.overallVolumePcr(), 1e-12),
                () -> assertEquals(0.5, result.nearAtmVolumePcr(), 1e-12),
                () -> assertEquals(1.0, result.otmVolumePcr(), 1e-12),
                () -> assertEquals(1.0, result.itmVolumePcr(), 1e-12),
                () -> assertEquals(36.0 / 15.0, result.rollingIntervalVolumePcr(), 1e-12)
        );
    }

    @Test
    void returnsNullRatiosForEmptyDataInvalidLegsAndZeroCallVolume() {
        assertNull(calculator.calculate(null).overallVolumePcr());
        assertNull(calculator.calculate(List.of()).rollingIntervalVolumePcr());

        VolumePcrCalculator.VolumePcrMetrics result = calculator.calculate(List.of(
                strike(true, MoneynessBucket.ATM, MoneynessBucket.ATM,
                        leg(-1L, 10L), leg(null, 10L)),
                strike(false, MoneynessBucket.OTM, MoneynessBucket.ITM,
                        leg(0L, 0L), leg(0L, 0L))
        ));

        assertAll(
                () -> assertNull(result.overallVolumePcr()),
                () -> assertNull(result.nearAtmVolumePcr()),
                () -> assertNull(result.rollingIntervalVolumePcr()),
                () -> assertNull(calculator.computeSingleStrikeVolumePcr(10L, 0L)),
                () -> assertNull(calculator.computeSingleStrikeVolumePcr(-1L, 10L)),
                () -> assertEquals(0.0, calculator.computeSingleStrikeVolumePcr(0L, 10L), 0.0)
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

    private static LegMetrics leg(Long cumulativeVolume, Long intervalVolumeDelta) {
        return new LegMetrics(
                null, null, null,
                true, true, true,
                null, null, null, null, null,
                cumulativeVolume, intervalVolumeDelta,
                null, null, null, null, null,
                StrikeAnalytics.OiBuildUpClassification.INSUFFICIENT_DATA,
                null, null, null, null
        );
    }
}
