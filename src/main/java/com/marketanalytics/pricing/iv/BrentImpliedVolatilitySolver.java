package com.marketanalytics.pricing.iv;

import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.pricing.black76.ForwardPriceResolver;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class BrentImpliedVolatilitySolver {

    private final BlackScholesMertonModel bsmModel;
    private final Black76Model black76Model;
    private final ImpliedVolatilityBoundsValidator boundsValidator;
    private final int maxIterations;
    private final double priceTolerance;
    private final double volMin;
    private final double volMax;

    @Autowired
    public BrentImpliedVolatilitySolver(
            BlackScholesMertonModel bsmModel,
            Black76Model black76Model,
            ImpliedVolatilityBoundsValidator boundsValidator,
            @Value("${analytics.pricing.iv-solver.max-iterations:100}") int maxIterations,
            @Value("${analytics.pricing.iv-solver.price-tolerance:0.000001}") double priceTolerance,
            @Value("${analytics.pricing.iv-solver.volatility-min:0.0001}") double volMin,
            @Value("${analytics.pricing.iv-solver.volatility-max:5.0}") double volMax
    ) {
        this.bsmModel = bsmModel;
        this.black76Model = black76Model;
        this.boundsValidator = boundsValidator;
        this.maxIterations = Math.max(10, maxIterations);
        this.priceTolerance = Math.max(1e-8, priceTolerance);
        this.volMin = Math.max(1e-4, volMin);
        this.volMax = Math.max(1.0, volMax);
    }

    public BrentImpliedVolatilitySolver(
            BlackScholesMertonModel bsmModel,
            ImpliedVolatilityBoundsValidator boundsValidator,
            int maxIterations,
            double priceTolerance,
            double volMin,
            double volMax
    ) {
        this(
                bsmModel,
                new Black76Model(new ForwardPriceResolver()),
                boundsValidator,
                maxIterations,
                priceTolerance,
                volMin,
                volMax
        );
    }

    public ImpliedVolatilityResult solve(PricingInput input) {
        return solve(input, PricingModelType.BLACK_SCHOLES_MERTON);
    }

    public ImpliedVolatilityResult solve(PricingInput input, PricingModelType modelType) {
        if (input == null || modelType == null || !Double.isFinite(input.timeToExpiryYears())
                || input.timeToExpiryYears() <= 0.0
                || !Double.isFinite(input.riskFreeRate())
                || !Double.isFinite(input.dividendYield())
                || !Double.isFinite(volMin)
                || !Double.isFinite(volMax)
                || volMax <= volMin) {
            return new ImpliedVolatilityResult(null, SolverConvergenceStatus.INVALID_INPUT, 0, Double.NaN);
        }

        if (modelType == PricingModelType.BLACK_76
                && (input.forwardPrice() == null || input.forwardPrice().signum() <= 0)) {
            return new ImpliedVolatilityResult(null, SolverConvergenceStatus.INVALID_INPUT, 0, Double.NaN);
        }

        var bounds = boundsValidator.computeBounds(input, modelType);
        BigDecimal marketPrice = input.marketPrice();

        if (marketPrice == null || !bounds.isPriceWithinBounds(marketPrice)) {
            return new ImpliedVolatilityResult(null, SolverConvergenceStatus.OUT_OF_NO_ARBITRAGE_BOUNDS, 0, 0.0);
        }

        double targetPrice = marketPrice.doubleValue();
        double low = volMin;
        double high = volMax;

        double fLow = calculatePrice(input, low, modelType) - targetPrice;
        double fHigh = calculatePrice(input, high, modelType) - targetPrice;

        if (!Double.isFinite(fLow) || !Double.isFinite(fHigh)) {
            return new ImpliedVolatilityResult(null, SolverConvergenceStatus.INVALID_INPUT, 0, Double.NaN);
        }
        if (fLow * fHigh > 0) {
            // Expand bracket once if possible
            high = volMax * 2.0;
            fHigh = calculatePrice(input, high, modelType) - targetPrice;
            if (!Double.isFinite(fHigh) || fLow * fHigh > 0) {
                return new ImpliedVolatilityResult(null, SolverConvergenceStatus.OUT_OF_NO_ARBITRAGE_BOUNDS, 0, Math.min(Math.abs(fLow), Math.abs(fHigh)));
            }
        }

        if (fLow == 0.0) {
            return new ImpliedVolatilityResult(low, SolverConvergenceStatus.CONVERGED, 0, 0.0);
        }
        if (fHigh == 0.0) {
            return new ImpliedVolatilityResult(high, SolverConvergenceStatus.CONVERGED, 0, 0.0);
        }

        double a = low, fa = fLow, b = high, fb = fHigh;
        if (Math.abs(fa) < Math.abs(fb)) {
            double tx = a; a = b; b = tx;
            double tf = fa; fa = fb; fb = tf;
        }
        double c = a, fc = fa;
        double d = c;
        boolean bisectedOnPreviousIteration = true;

        for (int iteration = 1; iteration <= maxIterations; iteration++) {
            if (Math.abs(fb) <= priceTolerance) {
                return new ImpliedVolatilityResult(b, SolverConvergenceStatus.CONVERGED, iteration - 1, fb);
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
                    ? Math.abs(b - c) < priceTolerance
                    : Math.abs(c - d) < priceTolerance;
            if (!Double.isFinite(s) || outsideBracket || insufficientProgress || bracketTooSmall) {
                s = (a + b) / 2.0;
                bisectedOnPreviousIteration = true;
            } else {
                bisectedOnPreviousIteration = false;
            }

            double fs = calculatePrice(input, s, modelType) - targetPrice;
            if (!Double.isFinite(fs)) {
                return new ImpliedVolatilityResult(null, SolverConvergenceStatus.INVALID_INPUT, iteration, Double.NaN);
            }
            d = c;
            c = b;
            fc = fb;
            if (fa * fs < 0.0) {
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

        return new ImpliedVolatilityResult(b, SolverConvergenceStatus.MAX_ITERATIONS_EXCEEDED, maxIterations, fb);
    }

    private double calculatePrice(PricingInput input, double volatility, PricingModelType modelType) {
        return switch (modelType) {
            case BLACK_SCHOLES_MERTON -> bsmModel.calculateUnroundedPrice(input, volatility);
            case BLACK_76 -> black76Model.calculateUnroundedPrice(input, volatility);
        };
    }
}