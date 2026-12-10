package com.marketanalytics.pricing.service;

import com.marketanalytics.greeks.calculator.*;
import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.pricing.black76.ForwardPriceResolver;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.pricing.iv.ImpliedVolatilityBoundsValidator;
import com.marketanalytics.pricing.iv.SolverConvergenceStatus;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IndependentOptionBenchmarkTest {
    private final BlackScholesMertonModel bsm = new BlackScholesMertonModel();
    private final Black76Model black76 = new Black76Model(new ForwardPriceResolver());
    private final BrentImpliedVolatilitySolver solver = new BrentImpliedVolatilitySolver(
            bsm, new ImpliedVolatilityBoundsValidator(), 100, 0.000001, 0.0001, 5.0);
    private final BlackScholesGreeksCalculator greeks = new BlackScholesGreeksCalculator(
            new DeltaCalculator(), new GammaCalculator(), new ThetaCalculator(),
            new VegaCalculator(), new RhoCalculator());

    @Test
    void bsmCallAndPutMatchIndependentBenchmarks() {
        verify(PricingModelType.BLACK_SCHOLES_MERTON, OptionType.CE,
                10.450583572, 0.636830643, 0.018762017, -6.414027551, 37.524034387, 53.232480774);
        verify(PricingModelType.BLACK_SCHOLES_MERTON, OptionType.PE,
                5.573526022, -0.363169357, 0.018762017, -1.657880429, 37.524034387, -41.890461834);
    }

    @Test
    void black76CallAndPutMatchIndependentBenchmarks() {
        verify(PricingModelType.BLACK_76, OptionType.CE,
                7.577082146, 0.513500118, 0.018879647, -3.397075331, 37.759294313, -7.577082159);
        verify(PricingModelType.BLACK_76, OptionType.PE,
                7.577082146, -0.437729306, 0.018879647, -3.397075331, 37.759294313, -7.577082159);
    }

    private void verify(PricingModelType model, OptionType type, double price,
                        double delta, double gamma, double theta, double vega, double rho) {
        BigDecimal hundred = new BigDecimal("100");
        LocalDate expiry = LocalDate.of(2026, 12, 31);
        PricingInput input = new PricingInput(1L, "NIFTY", expiry, hundred, hundred, hundred,
                BigDecimal.valueOf(price), null, null, type, 1.0, 0.05, 0.0,
                new BigDecimal("0.05"), "TEST");
        double actual = model == PricingModelType.BLACK_76
                ? black76.calculatePrice(input, 0.2).doubleValue()
                : bsm.calculatePrice(input, 0.2).doubleValue();
        assertEquals(price, actual, 0.0002);
        var iv = solver.solve(input, model);
        assertEquals(SolverConvergenceStatus.CONVERGED, iv.status());
        assertEquals(0.2, iv.impliedVolatility(), 0.00002);

        Instant time = Instant.parse("2026-01-01T04:00:00Z");
        var calculated = greeks.calculateAnalytical(GreeksInput.fromPricing(
                input, null, 0.2, model, GreeksConvention.standardIndianIndexConvention(),
                time, time, time));
        assertEquals(delta, calculated.delta(), 0.00002);
        assertEquals(gamma, calculated.gamma(), 0.000001);
        assertEquals(theta, calculated.thetaAnnual(), 0.0001);
        assertEquals(vega, calculated.vegaRaw(), 0.0001);
        assertEquals(rho, calculated.rhoRaw(), 0.0001);
    }
}
