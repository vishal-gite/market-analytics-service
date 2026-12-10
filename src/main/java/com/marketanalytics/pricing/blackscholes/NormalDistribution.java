package com.marketanalytics.pricing.blackscholes;

public class NormalDistribution {

    private static final double INV_SQRT_2PI = 0.3989422804014327;

    /**
     * Standard normal cumulative distribution function N(x) using Hart's rational approximation.
     */
    public static double cdf(double x) {
        double l = Math.abs(x);
        double k = 1.0 / (1.0 + 0.2316419 * l);
        double w = 1.0 - INV_SQRT_2PI * Math.exp(-0.5 * l * l) * (
                ((((1.330274429 * k - 1.821255978) * k + 1.781477937) * k - 0.356563782) * k + 0.319381530) * k
        );
        return x < 0.0 ? 1.0 - w : w;
    }

    /**
     * Standard normal probability density function φ(x).
     */
    public static double pdf(double x) {
        return INV_SQRT_2PI * Math.exp(-0.5 * x * x);
    }
}