package com.marketanalytics.liquidity.depth;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class LiquidityCalculatorTest {

    @Test
    void micropriceWeightsTheOpposingPriceByEachSideQuantity() {
        var result = new MicropriceCalculator().calculate(
                new BigDecimal("99"), 3, new BigDecimal("101"), 1, new BigDecimal("100")
        );

        assertEquals(new BigDecimal("100.5000"), result.microprice());
        assertEquals(new BigDecimal("0.5000"), result.micropriceMinusMidPrice());
    }

    @Test
    void depthImbalanceIsBoundedAndUndefinedForEmptyOrInvalidDepth() {
        DepthImbalanceCalculator calculator = new DepthImbalanceCalculator();

        assertEquals(0.5, calculator.calculateFromQuantities(3L, 1L), 1e-12);
        assertEquals(-1.0, calculator.calculateFromQuantities(0L, 4L), 1e-12);
        assertEquals(0.0, calculator.calculateFromQuantities(Long.MAX_VALUE, Long.MAX_VALUE), 1e-12);
        assertNull(calculator.calculateFromQuantities(0L, 0L));
        assertNull(calculator.calculateFromQuantities(-1L, 2L));
        assertNull(calculator.calculateFromWeightedDoubles(Double.POSITIVE_INFINITY, 1.0));
    }

    @Test
    void micropriceRejectsCrossedBooksAndZeroQueueQuantities() {
        MicropriceCalculator calculator = new MicropriceCalculator();

        assertNull(calculator.calculate(
                new BigDecimal("101"), 2, new BigDecimal("100"), 2, null
        ).microprice());
        assertNull(calculator.calculate(
                new BigDecimal("99"), 0, new BigDecimal("101"), 2, null
        ).microprice());
    }
}
