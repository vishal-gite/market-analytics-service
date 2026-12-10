package com.marketanalytics.futures.basis;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ImpliedCarryCalculatorTest {

    private final ImpliedCarryCalculator calculator = new ImpliedCarryCalculator();

    @Test
    void calculatesAnnualizedNetCostOfCarryFromTheForwardBasis() {
        double expected = Math.log(105.0 / 100.0) / 0.5;

        assertEquals(expected, calculator.calculate(new BigDecimal("100"), new BigDecimal("105"), 0.5), 1e-12);
    }

    @Test
    void rejectsNonPositiveExpiryOrMarketPrices() {
        assertNull(calculator.calculate(new BigDecimal("100"), new BigDecimal("105"), 0.0));
        assertNull(calculator.calculate(new BigDecimal("100"), BigDecimal.ZERO, 0.5));
    }
}
