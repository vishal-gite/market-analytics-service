package com.marketanalytics.futures.basis;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class FuturesBasisCalculatorTest {

    @Test
    void annualizesSimpleBasisAndComputesLogImpliedCarryIndependently() {
        BigDecimal spot = new BigDecimal("100");
        BigDecimal future = new BigDecimal("110");
        double timeToExpiry = 0.5;

        assertEquals(20.0, new AnnualizedBasisCalculator()
                .calculate(spot, future, timeToExpiry), 1e-12);
        assertEquals(Math.log(1.1) / timeToExpiry, new ImpliedCarryCalculator()
                .calculate(spot, future, timeToExpiry), 1e-12);
    }

    @Test
    void impliedCarryRejectsNonPositiveAndNonFiniteInputs() {
        ImpliedCarryCalculator calculator = new ImpliedCarryCalculator();

        assertNull(calculator.calculate(BigDecimal.ZERO, BigDecimal.TEN, 0.5));
        assertNull(calculator.calculate(BigDecimal.TEN, BigDecimal.ONE, Double.NaN));
        assertNull(calculator.calculate(BigDecimal.TEN, BigDecimal.ONE, 0.0));
        assertNull(new AnnualizedBasisCalculator().calculate(
                BigDecimal.TEN, BigDecimal.ZERO, 0.5
        ));
    }
}
