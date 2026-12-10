package com.marketanalytics.greeks.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Explicitly records the mathematical unit conventions used to compute OptionGreeks.
 * Prevents downstream misinterpretation of daily vs annual Theta or 1% vs 1.0 Vega.
 */
public record GreeksConvention(
        int thetaDayCountBasis,
        VegaUnitConvention vegaUnit,
        RhoUnitConvention rhoUnit,
        double minTimeToExpiryYearsThreshold
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum VegaUnitConvention {
        ONE_PERCENT_IV_POINT(0.01),
        UNIT_VOLATILITY(1.0);

        private final double scaleFactor;

        VegaUnitConvention(double scaleFactor) {
            this.scaleFactor = scaleFactor;
        }

        public double scaleFactor() {
            return scaleFactor;
        }
    }

    public enum RhoUnitConvention {
        ONE_PERCENT_RATE_POINT(0.01),
        UNIT_RATE(1.0);

        private final double scaleFactor;

        RhoUnitConvention(double scaleFactor) {
            this.scaleFactor = scaleFactor;
        }

        public double scaleFactor() {
            return scaleFactor;
        }
    }

    public GreeksConvention {
        if (thetaDayCountBasis <= 0) {
            throw new IllegalArgumentException("thetaDayCountBasis must be strictly positive: " + thetaDayCountBasis);
        }
        Objects.requireNonNull(vegaUnit, "vegaUnit cannot be null");
        Objects.requireNonNull(rhoUnit, "rhoUnit cannot be null");
        if (minTimeToExpiryYearsThreshold <= 0.0) {
            throw new IllegalArgumentException("minTimeToExpiryYearsThreshold must be strictly positive");
        }
    }

    public static GreeksConvention standardIndianIndexConvention() {
        return new GreeksConvention(
                365,
                VegaUnitConvention.ONE_PERCENT_IV_POINT,
                RhoUnitConvention.ONE_PERCENT_RATE_POINT,
                1.0 / (365.0 * 24.0 * 60.0) // 1 minute minimum before expiry singularity
        );
    }
}