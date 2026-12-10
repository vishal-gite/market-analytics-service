package com.marketanalytics.greeks.validation;

import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.greeks.model.OptionGreeks;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Enforces strict mathematical domain and singularity invariants on Greeks inputs and outputs.
 */
@Component
public class GreeksSanityValidator {

    private static final double DOMAIN_EPSILON = 1e-6;
    private static final double NEAR_EXPIRY_HOURS_THRESHOLD_YEARS = 2.0 / (365.0 * 24.0); // 2 hours

    public record GreeksValidationOutcome(
            boolean valid,
            boolean expiredAtMaturity,
            boolean missingOrInvalidIv,
            boolean nearExpiryProvisional,
            List<String> flags
    ) {}

    public GreeksValidationOutcome validateInputBeforeCalculation(GreeksInput input) {
        List<String> flags = new ArrayList<>();
        if (input == null) {
            return new GreeksValidationOutcome(false, false, false, false, List.of("GREEKS_INPUT_NULL"));
        }

        if (input.spotPrice() == null || input.spotPrice().compareTo(BigDecimal.ZERO) <= 0) {
            flags.add("NON_POSITIVE_SPOT_PRICE");
        }
        if (input.strikePrice() == null || input.strikePrice().compareTo(BigDecimal.ZERO) <= 0) {
            flags.add("NON_POSITIVE_STRIKE_PRICE");
        }

        // At expiry T <= 0: standard BSM formulas become singular; do not emit normal Greeks
        if (!Double.isFinite(input.timeToExpiryYears())) {
            flags.add("NON_FINITE_TIME_TO_EXPIRY");
        } else if (input.timeToExpiryYears() <= 0.0) {
            flags.add("CONTRACT_AT_OR_PAST_EXPIRY_SINGULARITY");
            return new GreeksValidationOutcome(false, true, false, false, List.copyOf(flags));
        }

        if (!Double.isFinite(input.riskFreeRate())) {
            flags.add("NON_FINITE_RISK_FREE_RATE");
        }
        if (!Double.isFinite(input.dividendYield())) {
            flags.add("NON_FINITE_DIVIDEND_YIELD");
        }
        if (!Double.isFinite(input.impliedVolatility()) || input.impliedVolatility() <= 0.0) {
            flags.add("INVALID_OR_NON_CONVERGENT_IV");
            return new GreeksValidationOutcome(false, false, true, false, List.copyOf(flags));
        }
        if (input.pricingModelType() == PricingModelType.BLACK_76
                && (input.forwardPrice() == null || input.forwardPrice().signum() <= 0)) {
            flags.add("BLACK_76_REQUIRES_POSITIVE_FORWARD_PRICE");
        }

        boolean nearExpiry = input.timeToExpiryYears() <= Math.max(
                input.convention().minTimeToExpiryYearsThreshold(),
                NEAR_EXPIRY_HOURS_THRESHOLD_YEARS
        );
        if (nearExpiry) {
            flags.add("NEAR_EXPIRY_PIN_RISK_WINDOW");
        }

        return new GreeksValidationOutcome(flags.isEmpty() || (flags.size() == 1 && nearExpiry), false, false, nearExpiry, List.copyOf(flags));
    }

    public GreeksValidationOutcome validateCalculatedGreeks(GreeksInput input, OptionGreeks greeks) {
        List<String> flags = new ArrayList<>();
        if (greeks == null) {
            return new GreeksValidationOutcome(false, false, false, false, List.of("GREEKS_OUTPUT_NULL"));
        }

        // 1. Check NaN / Infinity across all derivatives
        if (!isFinite(greeks.delta())
                || !isFinite(greeks.gamma())
                || !isFinite(greeks.thetaPerDay())
                || !isFinite(greeks.thetaAnnual())
                || !isFinite(greeks.vegaPerIvPoint())
                || !isFinite(greeks.vegaRaw())
                || !isFinite(greeks.rhoPerRatePoint())
                || !isFinite(greeks.rhoRaw())
                || !isFinite(greeks.d1())
                || !isFinite(greeks.d2())) {
            flags.add("NON_FINITE_GREEK_VALUE_DETECTED");
            return new GreeksValidationOutcome(false, false, false, false, List.copyOf(flags));
        }

        // The model-coordinate discount can exceed one with negative rates or yields.
        double discountRate = input.pricingModelType() == PricingModelType.BLACK_76
                ? input.riskFreeRate() : input.dividendYield();
        double deltaLimit = Math.exp(-discountRate * input.timeToExpiryYears());
        if (input.isCall()) {
            if (greeks.delta() < -DOMAIN_EPSILON || greeks.delta() > deltaLimit + DOMAIN_EPSILON) {
                flags.add("CALL_DELTA_OUTSIDE_VALID_DOMAIN:" + greeks.delta());
            }
        } else {
            if (greeks.delta() < -deltaLimit - DOMAIN_EPSILON || greeks.delta() > DOMAIN_EPSILON) {
                flags.add("PUT_DELTA_OUTSIDE_VALID_DOMAIN:" + greeks.delta());
            }
        }

        // 3. Gamma non-negativity check
        if (greeks.gamma() < -DOMAIN_EPSILON) {
            flags.add("NEGATIVE_GAMMA_VIOLATION:" + greeks.gamma());
        }

        // 4. Vega non-negativity check
        if (greeks.vegaRaw() < -DOMAIN_EPSILON || greeks.vegaPerIvPoint() < -DOMAIN_EPSILON) {
            flags.add("NEGATIVE_VEGA_VIOLATION:" + greeks.vegaPerIvPoint());
        }

        // 5. Near-expiry extreme ATM Gamma flag
        boolean nearExpiry = input.timeToExpiryYears() <= NEAR_EXPIRY_HOURS_THRESHOLD_YEARS;
        if (nearExpiry) {
            flags.add("NEAR_EXPIRY_PROVISIONAL_GREEKS");
        }

        boolean valid = flags.stream().noneMatch(f ->
                f.startsWith("CALL_DELTA_")
                        || f.startsWith("PUT_DELTA_")
                        || f.startsWith("NEGATIVE_")
                        || f.startsWith("NON_FINITE_")
        );

        return new GreeksValidationOutcome(valid, false, false, nearExpiry, List.copyOf(flags));
    }

    private boolean isFinite(double value) {
        return !Double.isNaN(value) && !Double.isInfinite(value);
    }
}
