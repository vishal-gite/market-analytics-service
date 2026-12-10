package com.marketanalytics.pricing.black76;

import com.marketanalytics.pricing.model.PricingInput;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class ForwardPriceResolver {

    /**
     * Resolves forward price F. If explicit forward/futures price is provided, uses it.
     * Otherwise computes cost-of-carry forward F = S * exp((r - q) * T).
     */
    public BigDecimal resolveForwardPrice(PricingInput input) {
        if (input.forwardPrice() != null && input.forwardPrice().compareTo(BigDecimal.ZERO) > 0) {
            return input.forwardPrice();
        }
        double s = input.spotPrice().doubleValue();
        double r = input.riskFreeRate();
        double q = input.dividendYield();
        double t = input.timeToExpiryYears();

        double forward = s * Math.exp((r - q) * t);
        return BigDecimal.valueOf(forward).setScale(4, RoundingMode.HALF_UP);
    }
}