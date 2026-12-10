package com.marketanalytics.pricing.model;

import com.marketanalytics.pricing.iv.SolverConvergenceStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

public record PricingResult(
        long instrumentToken,
        PricingModelType modelType,
        BigDecimal theoreticalPrice,
        BigDecimal marketPrice,
        String priceSource,
        Double impliedVolatility,
        SolverConvergenceStatus ivConvergenceStatus,
        int ivIterations,
        Double vega,
        OptionPriceBounds noArbitrageBounds,
        boolean boundsValid,
        Instant calculatedAt,
        Instant marketAsOfTimestamp
) {
    public PricingResult(
            long instrumentToken,
            PricingModelType modelType,
            BigDecimal theoreticalPrice,
            BigDecimal marketPrice,
            String priceSource,
            Double impliedVolatility,
            SolverConvergenceStatus ivConvergenceStatus,
            int ivIterations,
            Double vega,
            OptionPriceBounds noArbitrageBounds,
            boolean boundsValid,
            Instant calculatedAt
    ) {
        this(
                instrumentToken,
                modelType,
                theoreticalPrice,
                marketPrice,
                priceSource,
                impliedVolatility,
                ivConvergenceStatus,
                ivIterations,
                vega,
                noArbitrageBounds,
                boundsValid,
                calculatedAt,
                calculatedAt
        );
    }

    public PricingResult {
        Objects.requireNonNull(modelType, "modelType cannot be null");
        Objects.requireNonNull(marketPrice, "marketPrice cannot be null");
        Objects.requireNonNull(priceSource, "priceSource cannot be null");
        Objects.requireNonNull(noArbitrageBounds, "noArbitrageBounds cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
    }

    public boolean hasCalibratedReprice() {
        return theoreticalPrice != null && (hasValidIv() || ivConvergenceStatus == SolverConvergenceStatus.ZERO_VOL_LIMIT);
    }

    public boolean hasValidIv() {
        return impliedVolatility != null
                && !Double.isNaN(impliedVolatility)
                && !Double.isInfinite(impliedVolatility)
                && impliedVolatility > 0.0
                && ivConvergenceStatus == SolverConvergenceStatus.CONVERGED;
    }
}
