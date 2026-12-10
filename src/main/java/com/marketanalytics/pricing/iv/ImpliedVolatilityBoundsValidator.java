package com.marketanalytics.pricing.iv;

import com.marketanalytics.pricing.model.OptionPriceBounds;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class ImpliedVolatilityBoundsValidator {

    public OptionPriceBounds computeBounds(PricingInput input) {
        return computeBounds(input, PricingModelType.BLACK_SCHOLES_MERTON);
    }

    public OptionPriceBounds computeBounds(PricingInput input, PricingModelType modelType) {
        double s = input.spotPrice().doubleValue();
        double k = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double q = input.dividendYield();

        double ert = Math.exp(-r * t);
        double eqt = Math.exp(-q * t);

        BigDecimal lower;
        BigDecimal upper;
        BigDecimal intrinsic;

        if (modelType == PricingModelType.BLACK_76) {
            if (input.forwardPrice() == null || input.forwardPrice().compareTo(BigDecimal.ZERO) <= 0) {
                throw new IllegalArgumentException("Black-76 price bounds require a positive forward price");
            }
            double forward = input.forwardPrice().doubleValue();
            double callLower = ert * Math.max(0.0, forward - k);
            double putLower = ert * Math.max(0.0, k - forward);
            double lowerVal = input.isCall() ? callLower : putLower;
            double upperVal = input.isCall() ? ert * forward : ert * k;
            intrinsic = BigDecimal.valueOf(lowerVal);
            lower = BigDecimal.valueOf(lowerVal);
            upper = BigDecimal.valueOf(upperVal);
        } else if (input.isCall()) {
            double intrinsicVal = Math.max(0.0, s * eqt - k * ert);
            double lowerVal = Math.max(0.0, s * eqt - k * ert);
            double upperVal = s * eqt;
            intrinsic = BigDecimal.valueOf(intrinsicVal);
            lower = BigDecimal.valueOf(lowerVal);
            upper = BigDecimal.valueOf(upperVal);
        } else {
            double intrinsicVal = Math.max(0.0, k * ert - s * eqt);
            double lowerVal = Math.max(0.0, k * ert - s * eqt);
            double upperVal = k * ert;
            intrinsic = BigDecimal.valueOf(intrinsicVal);
            lower = BigDecimal.valueOf(lowerVal);
            upper = BigDecimal.valueOf(upperVal);
        }

        return new OptionPriceBounds(
                lower.setScale(4, RoundingMode.HALF_UP),
                upper.setScale(4, RoundingMode.HALF_UP),
                intrinsic.setScale(4, RoundingMode.HALF_UP)
        );
    }
}