package com.marketanalytics.pricing.blackscholes;

public final class NormalDistribution {
    private static final double INV_SQRT_2PI = 0.3989422804014327;

    private NormalDistribution() {}

    /** West's rational approximation with continued-fraction far tails. */
    public static double cdf(double x) {
        if (x == 0) return .5;
        double y = Math.abs(x);
        double tail;
        if (y > 38.5) {
            tail = 0;
        } else if (y < 7.071067811865475) {
            double n = (((((.0352624965998911 * y + .700383064443688) * y + 6.37396220353165)
                    * y + 33.912866078383) * y + 112.079291497871) * y + 221.213596169931) * y + 220.206867912376;
            double d = ((((((.0883883476483184 * y + 1.75566716318264) * y + 16.064177579207)
                    * y + 86.7807322029461) * y + 296.564248779674) * y + 637.333633378831)
                    * y + 793.826512519948) * y + 440.413735824752;
            tail = Math.exp(-.5 * y * y) * n / d;
        } else {
            tail = pdf(y) / (y + 1 / (y + 2 / (y + 3 / (y + 4 / (y + .65)))));
        }
        return x < 0 ? tail : 1 - tail;
    }

    public static double pdf(double x) {
        return INV_SQRT_2PI * Math.exp(-.5 * x * x);
    }
}
