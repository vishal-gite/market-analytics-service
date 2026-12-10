package com.marketanalytics.pricing.black76;

import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class Black76Model {

    private final ForwardPriceResolver forwardResolver;

    public Black76Model(ForwardPriceResolver forwardResolver) {
        this.forwardResolver = forwardResolver;
    }

    public PricingModelType getModelType() {
        return PricingModelType.BLACK_76;
    }

    public BigDecimal calculatePrice(PricingInput input, double volatility) {
        return BigDecimal.valueOf(calculateUnroundedPrice(input, volatility)).setScale(4, RoundingMode.HALF_UP);
    }

    public double calculateUnroundedPrice(PricingInput input, double volatility) {
        double f = forwardResolver.resolveForwardPrice(input).doubleValue();
        double k = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double sigma = Math.max(0.0001, volatility);

        if (t <= 0.0) {
            double intrinsic = input.isCall() ? Math.max(0.0, f - k) : Math.max(0.0, k - f);
            return intrinsic;
        }

        double sqrtT = Math.sqrt(t);
        double d1 = (Math.log(f / k) + 0.5 * sigma * sigma * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;

        double ert = Math.exp(-r * t);
        double price;
        if (input.isCall()) {
            price = ert * (f * NormalDistribution.cdf(d1) - k * NormalDistribution.cdf(d2));
        } else {
            price = ert * (k * NormalDistribution.cdf(-d2) - f * NormalDistribution.cdf(-d1));
        }

        return Math.max(0.0, price);
    }

    public double calculateVega(PricingInput input, double volatility) {
        double forward = forwardResolver.resolveForwardPrice(input).doubleValue();
        double strike = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        if (t <= 0.0 || volatility <= 0.0) {
            return 0.0;
        }
        double sigma = Math.max(0.0001, volatility);
        double sqrtT = Math.sqrt(t);
        double d1 = (Math.log(forward / strike) + 0.5 * sigma * sigma * t) / (sigma * sqrtT);
        return Math.exp(-input.riskFreeRate() * t)
                * forward
                * NormalDistribution.pdf(d1)
                * sqrtT;
    }
}