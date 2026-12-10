package com.marketanalytics.greeks.calculator;

import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.model.PricingModelType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BlackScholesGreeksCalculatorTest {

    private final BlackScholesGreeksCalculator calculator = new BlackScholesGreeksCalculator(
            new DeltaCalculator(),
            new GammaCalculator(),
            new ThetaCalculator(),
            new VegaCalculator(),
            new RhoCalculator()
    );

    @Test
    void blackScholesAnalyticalGreeksMatchFiniteDifferences() {
        assertAnalyticalMatchesFiniteDifferences(input(PricingModelType.BLACK_SCHOLES_MERTON));
    }

    @Test
    void black76AnalyticalGreeksMatchFiniteDifferences() {
        assertAnalyticalMatchesFiniteDifferences(input(PricingModelType.BLACK_76));
    }

    private void assertAnalyticalMatchesFiniteDifferences(GreeksInput input) {
        var analytical = calculator.calculateAnalytical(input);
        var finiteDifference = calculator.calculateFiniteDifferenceApproximation(input);

        assertEquals(finiteDifference.delta(), analytical.delta(), 2e-5);
        assertEquals(finiteDifference.gamma(), analytical.gamma(), 1e-5);
        assertEquals(finiteDifference.thetaAnnual(), analytical.thetaAnnual(), 1e-3);
        assertEquals(finiteDifference.vegaRaw(), analytical.vegaRaw(), 1e-3);
        assertEquals(finiteDifference.rhoRaw(), analytical.rhoRaw(), 1e-3);
    }

    private static GreeksInput input(PricingModelType modelType) {
        UUID masterVersion = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        LocalDate expiry = LocalDate.of(2026, 12, 31);
        InstrumentIdentity identity = InstrumentIdentity.forOption(
                "NFO", "NIFTY26DEC100CE", masterVersion,
                "NIFTY", expiry, new BigDecimal("100"), OptionType.CE
        );
        Instant now = Instant.parse("2026-01-01T04:00:00Z");
        return new GreeksInput(
                123L,
                identity,
                "NIFTY",
                expiry,
                OptionType.CE,
                new BigDecimal("100"),
                new BigDecimal("105"),
                new BigDecimal("100"),
                1.0,
                0.05,
                0.01,
                0.20,
                "MID_PRICE",
                modelType,
                GreeksConvention.standardIndianIndexConvention(),
                now,
                now,
                now
        );
    }
}
