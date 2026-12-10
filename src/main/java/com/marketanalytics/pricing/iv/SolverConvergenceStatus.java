package com.marketanalytics.pricing.iv;

public enum SolverConvergenceStatus {
    CONVERGED,
    MAX_ITERATIONS_EXCEEDED,
    OUT_OF_NO_ARBITRAGE_BOUNDS,
    ZERO_VEGA,
    INVALID_INPUT
}