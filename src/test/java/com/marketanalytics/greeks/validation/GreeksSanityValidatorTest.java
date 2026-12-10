package com.marketanalytics.greeks.validation;

import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.model.PricingModelType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GreeksSanityValidatorTest {

    private final GreeksSanityValidator validator = new GreeksSanityValidator();

    @Test
    void rejectsNonFiniteTimeAndRatesBeforeCalculation() {
        assertFalse(validator.validateInputBeforeCalculation(input(
                PricingModelType.BLACK_SCHOLES_MERTON, null, Double.POSITIVE_INFINITY, 0.05, 0.0
        )).valid());
        assertFalse(validator.validateInputBeforeCalculation(input(
                PricingModelType.BLACK_SCHOLES_MERTON, null, 1.0, Double.NaN, 0.0
        )).valid());
        assertFalse(validator.validateInputBeforeCalculation(input(
                PricingModelType.BLACK_SCHOLES_MERTON, null, 1.0, 0.05, Double.NEGATIVE_INFINITY
        )).valid());
    }

    @Test
    void negativeDiscountRatesCanProduceCallDeltaAboveOne() {
        var calculator = new com.marketanalytics.greeks.calculator.BlackScholesGreeksCalculator();
        var fixedForward = input(PricingModelType.BLACK_76, new BigDecimal("500"), 1, -.05, 0);
        var spot = input(PricingModelType.BLACK_SCHOLES_MERTON, null, 1, .5, -.1);
        for (var modelInput : java.util.List.of(fixedForward, spot)) {
            var greeks = calculator.calculateAnalytical(modelInput);
            assertTrue(greeks.delta() > 1);
            assertTrue(validator.validateCalculatedGreeks(modelInput, greeks).valid());
        }
    }

    @Test
    void black76RequiresPositiveForwardPrice() {
        assertFalse(validator.validateInputBeforeCalculation(input(
                PricingModelType.BLACK_76, null, 1.0, 0.05, 0.0
        )).valid());
        assertTrue(validator.validateInputBeforeCalculation(input(
                PricingModelType.BLACK_76, new BigDecimal("105"), 1.0, 0.05, 0.0
        )).valid());
    }

    private static GreeksInput input(
            PricingModelType modelType,
            BigDecimal forward,
            double time,
            double rate,
            double dividend
    ) {
        Instant timestamp = Instant.parse("2026-11-10T09:30:00Z");
        return new GreeksInput(
                1L,
                null,
                "NIFTY",
                LocalDate.of(2026, 12, 31),
                OptionType.CE,
                new BigDecimal("100"),
                forward,
                new BigDecimal("100"),
                time,
                rate,
                dividend,
                0.2,
                "TEST",
                modelType,
                GreeksConvention.standardIndianIndexConvention(),
                timestamp,
                timestamp,
                timestamp
        );
    }
}
