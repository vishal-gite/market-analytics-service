package com.marketanalytics.pricing.service;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula.Input;
import com.marketanalytics.pricing.model.PricingModelType;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PremiumAttributionTest {
    @Test
    void combinedShockAgreesWithIndependentDecimalOracleInBothCoordinates() {
        // Difference of independent Decimal prices, not the production price function.
        double[] expected = {.033674817012820899, -.024113540942006799,
                .031988977561864705, -.018168211854844737};
        double[] residual = {1.07571581299812e-5, 1.07755448081202e-5, -1.93527619785969e-6, 6.13121214865e-8};
        int index = 0;
        for (var model : new PricingModelType[]{PricingModelType.BLACK_SCHOLES_MERTON, PricingModelType.BLACK_76}) {
            for (boolean call : new boolean[]{true, false}) {
                var initial = new Input(model, call, 101, 100, .4, -.01, .032);
                var end = new Input(model, call, 101.05, 100, .3999, -.0099, .0319);
                var result = PremiumAttribution.change(initial, .24, end, .2402);
                assertEquals(expected[index], result.exactModelChange(), 2e-12);
                assertEquals(result.exactModelChange(), result.components().selectedSecondOrder()
                        + result.approximationResidual(), 1e-15);
                assertEquals(residual[index++], result.approximationResidual(), 2e-12);
                assertEquals(model == PricingModelType.BLACK_76, result.components().yield() == 0);
            }
        }
    }
}
