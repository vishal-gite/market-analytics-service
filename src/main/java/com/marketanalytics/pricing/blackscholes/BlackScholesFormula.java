package com.marketanalytics.pricing.blackscholes;

import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import java.util.Objects;

public final class BlackScholesFormula {
    public static final String VERSION = "european-lognormal-v3";

    private BlackScholesFormula() {}

    public record Input(PricingModelType model, boolean call, double underlying, double strike,
                        double time, double rate, double yield) {
        public Input {
            Objects.requireNonNull(model);
            if (!positive(underlying) || !positive(strike) || !Double.isFinite(time) || time < 0
                    || !Double.isFinite(rate) || !Double.isFinite(yield)) {
                throw new IllegalArgumentException("Invalid model inputs");
            }
        }

        public static Input from(PricingInput input, PricingModelType model) {
            var coordinate = model == PricingModelType.BLACK_76 ? input.forwardPrice() : input.spotPrice();
            if (coordinate == null) throw new IllegalArgumentException("Missing pricing coordinate");
            return new Input(model, input.isCall(), coordinate.doubleValue(), input.strikePrice().doubleValue(),
                    input.timeToExpiryYears(), input.riskFreeRate(), input.dividendYield());
        }
    }

    public enum Status { INTERIOR, EXPIRY_PAYOFF, ZERO_VOLATILITY, NUMERICALLY_DEGENERATE }
    public record Greeks(double delta, double gamma, double theta, double vega, double rho,
                         double vanna, double volga, double charm) {
        public double thetaPerDay(int basis) { return theta / basis; }
        public double charmPerDay(int basis) { return charm / basis; }
        public double vegaPerPoint() { return vega * .01; }
        public double rhoPerPoint() { return rho * .01; }
        public double vannaPerPoint() { return vanna * .01; }
        public double volgaPerPointSquared() { return volga * .0001; }
    }

    public record Valuation(double price, double lowerBound, double upperBound, double coordinateIntrinsic,
                            double discountedExtrinsic, Status status, Greeks greeks, Double d1, Double d2) {}

    public static Prepared prepare(Input input) { return new Prepared(input); }

    /** Reuses discounts and log moneyness across volatility trials. */
    public static final class Prepared {
        private final Input input;
        private final boolean forward;
        private final double sign, a, x, k, rootTime, carry, moneyness, spread, lower;

        private Prepared(Input input) {
            this.input = input;
            forward = input.model() == PricingModelType.BLACK_76;
            sign = input.call() ? 1 : -1;
            double t = input.time();
            carry = forward ? 0 : input.rate() - input.yield();
            a = Math.exp(-(forward ? input.rate() : input.yield()) * t);
            x = input.underlying() * a;
            k = input.strike() * Math.exp(-input.rate() * t);
            rootTime = Math.sqrt(t);
            double diff = input.underlying() - input.strike();
            double logRatio = Math.abs(diff) <= input.strike() * .5 ? Math.log1p(diff / input.strike())
                    : Math.log(input.underlying()) - Math.log(input.strike());
            moneyness = t == 0 ? logRatio : Math.fma(carry, t, logRatio);
            spread = t == 0 ? diff : moneyness >= 0
                    ? -x * Math.expm1(-moneyness) : k * Math.expm1(moneyness);
            if (!positive(x) || !positive(k) || !Double.isFinite(spread) || !Double.isFinite(moneyness)) {
                throw new IllegalArgumentException("Discounted model coordinate out of range");
            }
            lower = Math.max(0, sign * spread);
        }

        public double lower() { return lower; }
        public double upper() { return input.call() ? x : k; }

        public double vega(double vol) {
            double w = width(vol);
            if (w == 0) return 0;
            return x * NormalDistribution.pdf(moneyness / w + .5 * w) * rootTime;
        }

        public double price(double vol) {
            double w = width(vol);
            if (w == 0) return lower;
            double center = moneyness / w;
            return lower + extrinsic(w, center, center + .5 * w, center - .5 * w);
        }

        public Valuation evaluate(double vol) {
            double w = width(vol);
            double intrinsic = Math.max(0, sign * (input.underlying() - input.strike()));
            if (w == 0) {
                var status = input.time() == 0 ? Status.EXPIRY_PAYOFF
                        : vol == 0 ? Status.ZERO_VOLATILITY : Status.NUMERICALLY_DEGENERATE;
                return new Valuation(lower, lower, upper(), intrinsic, 0, status, null, null, null);
            }
            double center = moneyness / w;
            double d1 = center + .5 * w, d2 = center - .5 * w;
            double extra = extrinsic(w, center, d1, d2), price = lower + extra;
            double delta = sign * a * NormalDistribution.cdf(sign * d1);
            double density = NormalDistribution.pdf(d1);
            double time = input.time(), rate = input.rate(), yield = input.yield();
            double vega = x * density * rootTime;
            double strikeTerm = sign * k * NormalDistribution.cdf(sign * d2);
            double gamma = a * density / w / input.underlying();
            double theta = -x * density * vol / (2 * rootTime)
                    + (forward ? rate * price : yield * input.underlying() * delta - rate * strikeTerm);
            double rho = forward ? -time * price : time * strikeTerm;
            double vanna = density == 0 ? 0 : -a * density * d2 / vol;
            double volga = density == 0 ? 0 : vega * d1 * d2 / vol;
            double charm = (forward ? rate : yield) * delta
                    - (density == 0 ? 0 : a * density * (carry / w - .5 * d2 / time));
            boolean finite = Double.isFinite(delta) && Double.isFinite(gamma) && Double.isFinite(theta)
                    && Double.isFinite(vega) && Double.isFinite(rho) && Double.isFinite(vanna)
                    && Double.isFinite(volga) && Double.isFinite(charm);
            return new Valuation(price, lower, upper(), intrinsic, extra,
                    finite ? Status.INTERIOR : Status.NUMERICALLY_DEGENERATE,
                    finite ? new Greeks(delta, gamma, theta, vega, rho, vanna, volga, charm) : null,
                    Double.isFinite(d1) ? d1 : null, Double.isFinite(d2) ? d2 : null);
        }

        private double extrinsic(double w, double center, double d1, double d2) {
            if (w < 1e-4 && Math.abs(center) <= 8) {
                // Integrate the density over the narrow CDF interval before subtracting the carry spread.
                double z = -Math.abs(center);
                double base = moneyness <= 0 ? x : k;
                double interval = NormalDistribution.pdf(z) * (1 + (z * z - 1) * w * w / 24);
                return Math.fma(base * interval, w, -Math.abs(spread) * NormalDistribution.cdf(z - .5 * w));
            }
            double first = moneyness <= 0 ? x * NormalDistribution.cdf(d1) : k * NormalDistribution.cdf(-d2);
            double second = moneyness <= 0 ? k * NormalDistribution.cdf(d2) : x * NormalDistribution.cdf(-d1);
            double result = first - second;
            if (result >= 0) return result;
            if (result >= -8 * Math.ulp(first)) return 0;
            throw new ArithmeticException("Negative time value outside roundoff budget");
        }

        private double width(double vol) {
            double width = vol * rootTime;
            if (!Double.isFinite(vol) || vol < 0 || !Double.isFinite(width)) {
                throw new IllegalArgumentException("Invalid model volatility");
            }
            return width;
        }
    }

    private static boolean positive(double value) { return Double.isFinite(value) && value > 0; }
}
