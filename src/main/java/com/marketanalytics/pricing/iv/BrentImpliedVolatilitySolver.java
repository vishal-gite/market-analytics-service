package com.marketanalytics.pricing.iv;

import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;

import static com.marketanalytics.pricing.iv.SolverConvergenceStatus.*;

@Component
public class BrentImpliedVolatilitySolver {

    private static final double VOL_TOLERANCE = 1e-12;
    private static final double NUMERICAL_VOL_RADIUS = 1e-7;
    public static final String MARKET_POLICY_VERSION = "half-tick-inverse-v1";
    private final double marketVolRadius;
    private final int maxIterations;
    private final double priceTolerance;
    private final double volMin;
    private final double volMax;

    @Autowired
    public BrentImpliedVolatilitySolver(
            @Value("${analytics.pricing.iv-solver.max-iterations:100}") int maxIterations,
            @Value("${analytics.pricing.iv-solver.price-tolerance:0.000001}") double priceTolerance,
            @Value("${analytics.pricing.iv-solver.volatility-min:0.0001}") double volMin,
            @Value("${analytics.pricing.iv-solver.volatility-max:5.0}") double volMax,
            @Value("${analytics.pricing.iv-solver.market-volatility-radius:0.05}") double marketVolRadius
    ) {
        if (maxIterations < 1 || !Double.isFinite(priceTolerance) || priceTolerance <= 0
                || !Double.isFinite(volMin) || !Double.isFinite(volMax) || volMin < 0 || volMax <= volMin
                || !Double.isFinite(marketVolRadius) || marketVolRadius <= 0) {
            throw new IllegalArgumentException("Invalid IV solver configuration");
        }
        this.maxIterations = maxIterations;
        this.priceTolerance = priceTolerance;
        this.volMin = volMin;
        this.volMax = volMax;
        this.marketVolRadius = marketVolRadius;
    }

    public BrentImpliedVolatilitySolver(int maxIterations, double priceTolerance, double volMin, double volMax) {
        this(maxIterations, priceTolerance, volMin, volMax, .05);
    }

    public record NumericalPolicy(int maxIterations, double priceTolerance, double volatilityMin,
                                  double volatilityMax, double marketRadius, String marketPolicyVersion) {}

    public NumericalPolicy numericalPolicy() {
        return new NumericalPolicy(maxIterations, priceTolerance, volMin, volMax, marketVolRadius, MARKET_POLICY_VERSION);
    }

    public ImpliedVolatilityResult solveMarket(BlackScholesFormula.Input input, double target, Double tickSize) {
        var solved = tickSize == null || tickSize <= 0 ? failure(UNAVAILABLE) : solve(input, target, tickSize);
        return solved.withMarketPolicy(new ImpliedVolatilityResult.MarketPolicy(MARKET_POLICY_VERSION,
                marketVolRadius, tickSize != null && Double.isFinite(tickSize) && tickSize > 0 ? tickSize : null));
    }

    public BrentImpliedVolatilitySolver(BlackScholesMertonModel bsmModel, Black76Model black76Model,
                                       ImpliedVolatilityBoundsValidator boundsValidator, int maxIterations,
                                       double priceTolerance, double volMin, double volMax) {
        this(maxIterations, priceTolerance, volMin, volMax);
    }

    public BrentImpliedVolatilitySolver(
            BlackScholesMertonModel bsmModel,
            ImpliedVolatilityBoundsValidator boundsValidator,
            int maxIterations,
            double priceTolerance,
            double volMin,
            double volMax
    ) {
        this(maxIterations, priceTolerance, volMin, volMax);
    }

    public ImpliedVolatilityResult solve(PricingInput input) {
        return solve(input, PricingModelType.BLACK_SCHOLES_MERTON);
    }

    public ImpliedVolatilityResult solve(PricingInput input, PricingModelType modelType) {
        if (input == null || modelType == null) return failure(INVALID_INPUT);
        try {
            return solve(BlackScholesFormula.Input.from(input, modelType),
                    input.marketPrice() == null ? null : input.marketPrice().doubleValue(),
                    input.tickSize() == null ? 0 : input.tickSize().doubleValue());
        } catch (IllegalArgumentException | ArithmeticException failure) {
            return failure(INVALID_INPUT);
        }
    }

    public ImpliedVolatilityResult solve(BlackScholesFormula.Input input, Double targetPrice) {
        return solve(input, targetPrice, 0);
    }

    public ImpliedVolatilityResult solve(BlackScholesFormula.Input input, Double targetPrice, double tickSize) {
        if (input == null || !Double.isFinite(tickSize) || tickSize < 0) return failure(INVALID_INPUT);
        if (input.time() == 0) return failure(EXPIRED);
        if (targetPrice == null) return failure(UNAVAILABLE);
        if (!Double.isFinite(targetPrice) || targetPrice < 0) return failure(INVALID_INPUT);
        try {
            return invert(BlackScholesFormula.prepare(input), targetPrice, tickSize);
        } catch (IllegalArgumentException | ArithmeticException failure) {
            return failure(INVALID_INPUT);
        }
    }

    private ImpliedVolatilityResult invert(BlackScholesFormula.Prepared model, double targetPrice, double tickSize) {
        if (targetPrice < model.lower() || targetPrice > model.upper()) {
            return failure(OUT_OF_NO_ARBITRAGE_BOUNDS);
        }
        if (targetPrice == model.upper()) return failure(UPPER_LIMIT);
        if (targetPrice == model.lower()) {
            if (tickSize > 0 && !covers(model, 0, marketVolRadius, targetPrice, .5 * tickSize)) {
                return result(null, UNIDENTIFIABLE, 0, 0, targetPrice);
            }
            return result(0.0, ZERO_VOL_LIMIT, 0, 0, targetPrice);
        }
        double low = volMin, high = volMax;
        double fLow = model.price(low) - targetPrice;
        double fHigh = model.price(high) - targetPrice;
        if (fLow > 0 || fHigh < 0) {
            return result(null, BRACKET_MISS, 0, Math.abs(fLow) < Math.abs(fHigh) ? fLow : fHigh, targetPrice);
        }
        if (fLow == 0) return calibrated(model, low, 0, 0, targetPrice, tickSize);
        if (fHigh == 0) return calibrated(model, high, 0, 0, targetPrice, tickSize);

        double a = low, fa = fLow, b = high, fb = fHigh;
        if (Math.abs(fa) < Math.abs(fb)) {
            double tx = a; a = b; b = tx;
            double tf = fa; fa = fb; fb = tf;
        }
        double c = a, fc = fa;
        double d = c;
        boolean bisectedOnPreviousIteration = true;

        for (int iteration = 1; iteration <= maxIterations; iteration++) {
            if (resolved(model, targetPrice, b, fb)) {
                return calibrated(model, b, iteration - 1, fb, targetPrice, tickSize);
            }

            double s;
            if (fa != fc && fb != fc) {
                s = a * fb * fc / ((fa - fb) * (fa - fc))
                        + b * fa * fc / ((fb - fa) * (fb - fc))
                        + c * fa * fb / ((fc - fa) * (fc - fb));
            } else {
                s = b - fb * (b - a) / (fb - fa);
            }

            double bound = (3.0 * a + b) / 4.0;
            boolean outsideBracket = s <= Math.min(bound, b) || s >= Math.max(bound, b);
            boolean insufficientProgress = bisectedOnPreviousIteration
                    ? Math.abs(s - b) >= Math.abs(b - c) / 2.0
                    : Math.abs(s - b) >= Math.abs(c - d) / 2.0;
            boolean bracketTooSmall = bisectedOnPreviousIteration
                    ? Math.abs(b - c) < VOL_TOLERANCE
                    : Math.abs(c - d) < VOL_TOLERANCE;
            if (!Double.isFinite(s) || outsideBracket || insufficientProgress || bracketTooSmall) {
                s = (a + b) / 2.0;
                bisectedOnPreviousIteration = true;
            } else {
                bisectedOnPreviousIteration = false;
            }

            double fs = model.price(s) - targetPrice;
            if (resolved(model, targetPrice, s, fs)) {
                return calibrated(model, s, iteration, fs, targetPrice, tickSize);
            }
            if (!Double.isFinite(fs)) {
                return failure(INVALID_INPUT);
            }
            d = c;
            c = b;
            fc = fb;
            if ((fa < 0) != (fs < 0)) {
                b = s;
                fb = fs;
            } else {
                a = s;
                fa = fs;
            }
            if (Math.abs(fa) < Math.abs(fb)) {
                double tx = a; a = b; b = tx;
                double tf = fa; fa = fb; fb = tf;
            }
        }

        return result(null, MAX_ITERATIONS_EXCEEDED, maxIterations, fb, targetPrice);
    }

    private boolean resolved(BlackScholesFormula.Prepared model, double target, double vol, double residual) {
        double error = Math.abs(residual);
        // A narrow local prediction stops the search. Acceptance still verifies the full inverse interval.
        return error == 0 || error <= priceTolerance
                && error <= .25 * NUMERICAL_VOL_RADIUS * model.vega(vol)
                && error <= .25 * NUMERICAL_VOL_RADIUS * Math.min(target - model.lower(), model.upper() - target);
    }

    private ImpliedVolatilityResult calibrated(BlackScholesFormula.Prepared model, double vol, int iterations,
                                               double residual, double target, double tickSize) {
        double vega = model.vega(vol);
        double numericalWidth = Math.ulp(target) / vega;
        double quoteWidth = (.5 * tickSize) / vega;
        boolean identified = vega > 0 && Double.isFinite(vega) && numericalWidth <= NUMERICAL_VOL_RADIUS
                && covers(model, vol, NUMERICAL_VOL_RADIUS, target, Math.ulp(target))
                && (tickSize == 0 || covers(model, vol, marketVolRadius, target, .5 * tickSize));
        return new ImpliedVolatilityResult(identified ? vol : null,
                identified ? CONVERGED : UNIDENTIFIABLE, iterations, residual, target, target + residual,
                volMin, volMax, Double.isFinite(vega) ? vega : null,
                tickSize > 0 && Double.isFinite(quoteWidth) ? quoteWidth : null);
    }

    private static boolean covers(BlackScholesFormula.Prepared model, double vol, double radius,
                                  double target, double premiumError) {
        double below = vol - radius;
        double upperPremium = target + premiumError;
        if (upperPremium >= model.upper() || model.price(vol + radius) < upperPremium) return false;
        // With zero in the interval, premiums below the deterministic floor add no feasible roots.
        return below <= 0 || model.price(below) <= target - premiumError;
    }

    private ImpliedVolatilityResult result(Double vol, SolverConvergenceStatus status, int iterations,
                                           double residual, double target) {
        return new ImpliedVolatilityResult(vol, status, iterations, residual, target,
                target + residual, volMin, volMax, null, null);
    }

    private static ImpliedVolatilityResult failure(SolverConvergenceStatus status) {
        return new ImpliedVolatilityResult(null, status, 0, null);
    }
}
