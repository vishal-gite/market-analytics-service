package com.qfae.pricing.iv;

import com.qfae.pricing.model.OptionPriceBounds;
import com.qfae.pricing.model.PricingInput;
import com.qfae.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import com.qfae.pricing.blackscholes.BlackScholesFormula;

@Component
public class ImpliedVolatilityBoundsValidator {

    public OptionPriceBounds computeBounds(PricingInput input) {
        return computeBounds(input, PricingModelType.BLACK_SCHOLES_MERTON);
    }

    public OptionPriceBounds computeBounds(PricingInput input, PricingModelType modelType) {
        var model = BlackScholesFormula.prepare(BlackScholesFormula.Input.from(input, modelType));
        var limit = model.evaluate(0);
        return new OptionPriceBounds(BigDecimal.valueOf(model.lower()), BigDecimal.valueOf(model.upper()),
                BigDecimal.valueOf(limit.coordinateIntrinsic()));
    }
}
