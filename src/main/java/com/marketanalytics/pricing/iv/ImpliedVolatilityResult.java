package com.marketanalytics.pricing.iv;

import java.util.Objects;

public record ImpliedVolatilityResult(
        Double impliedVolatility,
        SolverConvergenceStatus status,
        int iterations,
        double finalPriceResidual
) {
    public ImpliedVolatilityResult {
        Objects.requireNonNull(status, "status cannot be null");
    }

    public boolean isSuccess() {
        return status == SolverConvergenceStatus.CONVERGED && impliedVolatility != null;
    }
}