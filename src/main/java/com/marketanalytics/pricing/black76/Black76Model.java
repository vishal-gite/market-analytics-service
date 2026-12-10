package com.marketanalytics.pricing.black76;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class Black76Model {

    public Black76Model(ForwardPriceResolver forwardResolver) {
        java.util.Objects.requireNonNull(forwardResolver);
    }

    public PricingModelType getModelType() {
        return PricingModelType.BLACK_76;
    }

    public BigDecimal calculatePrice(PricingInput input, double volatility) {
        return BigDecimal.valueOf(calculateUnroundedPrice(input, volatility)).setScale(4, RoundingMode.HALF_UP);
    }

    public double calculateUnroundedPrice(PricingInput input, double volatility) {
        return BlackScholesFormula.prepare(BlackScholesFormula.Input.from(input, getModelType())).price(volatility);
    }

    public double calculateVega(PricingInput input, double volatility) {
        var greeks = BlackScholesFormula.prepare(BlackScholesFormula.Input.from(input, getModelType()))
                .evaluate(volatility).greeks();
        if (greeks == null) throw new IllegalArgumentException("Vega is unavailable at this model state");
        return greeks.vega();
    }
}
