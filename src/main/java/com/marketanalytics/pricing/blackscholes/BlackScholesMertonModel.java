package com.marketanalytics.pricing.blackscholes;

import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class BlackScholesMertonModel {

    public PricingModelType getModelType() {
        return PricingModelType.BLACK_SCHOLES_MERTON;
    }

    public BigDecimal calculatePrice(PricingInput input, double volatility) {
        return BigDecimal.valueOf(calculateUnroundedPrice(input, volatility)).setScale(4, RoundingMode.HALF_UP);
    }

    public double calculateUnroundedPrice(PricingInput input, double volatility) {
        BlackScholesFormula.CalculationOutputs outputs = BlackScholesFormula.compute(input, volatility);
        return input.isCall() ? outputs.callPrice() : outputs.putPrice();
    }

    public double calculateVega(PricingInput input, double volatility) {
        BlackScholesFormula.CalculationOutputs outputs = BlackScholesFormula.compute(input, volatility);
        return outputs.vega();
    }
}