package com.marketanalytics.quality.validator;

import com.marketanalytics.pricing.iv.ImpliedVolatilityBoundsValidator;
import com.marketanalytics.pricing.model.OptionPriceBounds;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.quality.model.AnalyticsQualityFlag;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import com.marketanalytics.quality.model.MetricQualityResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;

@Component
public class PricingInputValidator {

    private final ImpliedVolatilityBoundsValidator boundsValidator;

    public PricingInputValidator(ImpliedVolatilityBoundsValidator boundsValidator) {
        this.boundsValidator = boundsValidator;
    }

    public MetricQualityResult validatePricing(PricingInput input, boolean ivConverged) {
        return validatePricing(input, ivConverged, PricingModelType.BLACK_SCHOLES_MERTON);
    }

    public MetricQualityResult validatePricing(
            PricingInput input,
            boolean ivConverged,
            PricingModelType modelType
    ) {
        Set<AnalyticsQualityFlag> flags = EnumSet.noneOf(AnalyticsQualityFlag.class);
        if (input == null) {
            return new MetricQualityResult("PRICING", AnalyticsQualityStatus.INVALID, null, flags, null, Instant.now(), "PricingInput is null");
        }

        if (modelType == null
                || !Double.isFinite(input.timeToExpiryYears())
                || !Double.isFinite(input.riskFreeRate())
                || !Double.isFinite(input.dividendYield())
                || input.timeToExpiryYears() <= 0.0) {
            return new MetricQualityResult(
                    "PRICING",
                    AnalyticsQualityStatus.INVALID,
                    input.marketPrice(),
                    flags,
                    null,
                    Instant.now(),
                    "Pricing model or inputs are invalid, non-finite, or expired"
            );
        }

        if (input.bidPrice() == null || input.askPrice() == null) {
            flags.add(AnalyticsQualityFlag.MISSING_OPTION_BID_OR_ASK);
            return new MetricQualityResult(
                    "PRICING",
                    AnalyticsQualityStatus.INVALID,
                    input.marketPrice(),
                    flags,
                    null,
                    Instant.now(),
                    "Both option bid and ask prices are required for pricing"
            );
        }

        if (input.bidPrice().signum() <= 0 || input.askPrice().signum() <= 0
                || input.bidPrice().compareTo(input.askPrice()) > 0) {
            flags.add(AnalyticsQualityFlag.CROSS_MARKET_SPREAD);
            return new MetricQualityResult(
                    "PRICING",
                    AnalyticsQualityStatus.INVALID,
                    input.marketPrice(),
                    flags,
                    null,
                    Instant.now(),
                    "Option quote has a non-positive price or a crossed bid/ask market"
            );
        }

        OptionPriceBounds bounds;
        try {
            bounds = boundsValidator.computeBounds(input, modelType);
        } catch (IllegalArgumentException ex) {
            flags.add(AnalyticsQualityFlag.INVALID_PRICING_INPUT);
            return new MetricQualityResult(
                    "PRICING",
                    AnalyticsQualityStatus.INVALID,
                    input.marketPrice(),
                    flags,
                    null,
                    Instant.now(),
                    ex.getMessage()
            );
        }
        boolean withinBounds = bounds.isPriceWithinBounds(input.marketPrice());

        if (!withinBounds) {
            flags.add(AnalyticsQualityFlag.MARKET_PRICE_OUTSIDE_MODEL_BOUNDS);
        }
        if (!ivConverged) {
            flags.add(AnalyticsQualityFlag.NON_CONVERGENT_IV_SOLVER);
        }

        AnalyticsQualityStatus status;
        String msg;
        if (!withinBounds) {
            status = AnalyticsQualityStatus.INVALID;
            msg = "Market price outside theoretical no-arbitrage bounds";
        } else if (!ivConverged) {
            status = AnalyticsQualityStatus.NON_CONVERGENT;
            msg = "Implied volatility failed to converge";
        } else {
            status = AnalyticsQualityStatus.VALID;
            msg = "Pricing input and IV validation passed";
        }

        return new MetricQualityResult("PRICING", status, input.marketPrice(), flags, null, Instant.now(), msg);
    }
}
