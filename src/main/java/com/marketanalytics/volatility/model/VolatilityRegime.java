package com.marketanalytics.volatility.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents the classified market volatility regime along with the underlying empirical percentiles,
 * short-vs-long volatility ratios, VIX context, and hysteresis transition metadata.
 */
public record VolatilityRegime(
        String underlyingSymbol,
        RegimeState currentState,
        RegimeState previousState,
        boolean regimeTransitioned,
        boolean hysteresisSuppressedTransition,
        Double indiaVixLevel,
        Double shortWindowRealizedVol,
        Double longWindowRealizedVol,
        Double shortToLongRvRatio,
        Double frontAtmImpliedVol,
        Double ivMinusRvSpread,
        Double atmIvChangeShortWindow,
        Double realizedVolPercentile,
        Double impliedVolPercentile,
        Double vixPercentile,
        Instant regimeEnteredAt,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> classificationFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum RegimeState {
        LOW_VOLATILITY,
        NORMAL_VOLATILITY,
        HIGH_VOLATILITY,
        VOLATILITY_EXPANSION,
        VOLATILITY_CONTRACTION,
        UNKNOWN
    }

    public VolatilityRegime {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(currentState, "currentState cannot be null");
        Objects.requireNonNull(previousState, "previousState cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        classificationFlags = classificationFlags != null ? List.copyOf(classificationFlags) : List.of();
    }
}