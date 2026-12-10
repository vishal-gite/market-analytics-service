package com.marketanalytics.greeks.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

/**
 * Immutable representation of first-order and second-order option sensitivities (Greeks).
 * Exposes both standardized practical units (thetaPerDay, vegaPerIvPoint, rhoPerRatePoint)
 * and raw theoretical annual/unit derivatives.
 */
public record OptionGreeks(
        double delta,
        double gamma,
        double thetaPerDay,
        double thetaAnnual,
        double vegaPerIvPoint,
        double vegaRaw,
        double rhoPerRatePoint,
        double rhoRaw,
        double d1,
        double d2,
        GreeksConvention convention
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public OptionGreeks {
        Objects.requireNonNull(convention, "convention cannot be null");
    }

    public BigDecimal deltaDecimal() {
        return BigDecimal.valueOf(delta).setScale(6, RoundingMode.HALF_UP);
    }

    public BigDecimal gammaDecimal() {
        return BigDecimal.valueOf(gamma).setScale(8, RoundingMode.HALF_UP);
    }

    public BigDecimal thetaPerDayDecimal() {
        return BigDecimal.valueOf(thetaPerDay).setScale(6, RoundingMode.HALF_UP);
    }

    public BigDecimal vegaPerIvPointDecimal() {
        return BigDecimal.valueOf(vegaPerIvPoint).setScale(6, RoundingMode.HALF_UP);
    }

    public BigDecimal rhoPerRatePointDecimal() {
        return BigDecimal.valueOf(rhoPerRatePoint).setScale(6, RoundingMode.HALF_UP);
    }

    /**
     * Estimates first-order + second-order (Delta-Gamma) option premium change for a given underlying move dS:
     * dV ≈ Delta * dS + 0.5 * Gamma * (dS)^2
     */
    public double estimatePremiumChangeForSpotMove(double spotPriceChange) {
        return (delta * spotPriceChange) + (0.5 * gamma * spotPriceChange * spotPriceChange);
    }
}