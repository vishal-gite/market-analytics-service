package com.marketanalytics.pricing.iv;

public enum SolverConvergenceStatus {
    CONVERGED,
    MAX_ITERATIONS_EXCEEDED,
    OUT_OF_NO_ARBITRAGE_BOUNDS,
    ZERO_VEGA,
    ZERO_VOL_LIMIT,
    UNIDENTIFIABLE,
    UPPER_LIMIT,
    BRACKET_MISS,
    UNAVAILABLE,
    EXPIRED,
    INVALID_INPUT
}