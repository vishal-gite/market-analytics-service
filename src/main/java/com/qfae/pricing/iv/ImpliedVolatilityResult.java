package com.qfae.pricing.iv;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

public record ImpliedVolatilityResult(
        Double impliedVolatility,
        SolverConvergenceStatus status,
        int iterations,
        Double finalPriceResidual,
        Double targetPremium,
        Double repricedPremium,
        Double bracketLow,
        Double bracketHigh,
        Double rawVega,
        Double halfTickVolatilityUncertainty,
        MarketPolicy marketPolicy
) {
    public record MarketPolicy(String version, double volatilityRadius, Double tickSize) {}

    public ImpliedVolatilityResult(Double impliedVolatility, SolverConvergenceStatus status, int iterations,
                                   Double finalPriceResidual, Double targetPremium, Double repricedPremium,
                                   Double bracketLow, Double bracketHigh, Double rawVega, Double halfTickVolatilityUncertainty) {
        this(impliedVolatility, status, iterations, finalPriceResidual, targetPremium, repricedPremium,
                bracketLow, bracketHigh, rawVega, halfTickVolatilityUncertainty, null);
    }

    public ImpliedVolatilityResult withMarketPolicy(MarketPolicy policy) {
        return new ImpliedVolatilityResult(impliedVolatility, status, iterations, finalPriceResidual, targetPremium,
                repricedPremium, bracketLow, bracketHigh, rawVega, halfTickVolatilityUncertainty, policy);
    }
    public ImpliedVolatilityResult(Double impliedVolatility, SolverConvergenceStatus status, int iterations,
                                   Double finalPriceResidual) {
        this(impliedVolatility, status, iterations, finalPriceResidual, null, null, null, null, null, null);
    }

    public ImpliedVolatilityResult {
        Objects.requireNonNull(status, "status cannot be null");
    }

    @JsonProperty(access = JsonProperty.Access.READ_ONLY)
    public boolean isSuccess() {
        return (status == SolverConvergenceStatus.CONVERGED || status == SolverConvergenceStatus.ZERO_VOL_LIMIT)
                && impliedVolatility != null && Double.isFinite(impliedVolatility);
    }
}
