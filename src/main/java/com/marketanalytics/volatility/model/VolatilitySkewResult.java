package com.marketanalytics.volatility.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

/**
 * Immutable output of the Volatility Skew Engine for a given underlying and expiry.
 * Separates strike-moneyness OTM skew from true Delta-interpolated 25-Delta Risk Reversal and Butterfly.
 */
public record VolatilitySkewResult(
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal atmStrikePrice,
        Double atmImpliedVolatility,
        BigDecimal referenceOtmPutStrike,
        Double otmPutImpliedVolatility,
        Double putSkew,
        BigDecimal referenceOtmCallStrike,
        Double otmCallImpliedVolatility,
        Double callSkew,
        Double call25DeltaIv,
        Double put25DeltaIv,
        Double riskReversal25Delta,
        Double butterfly25Delta,
        Double logMoneynessSkewSlope,
        boolean deltaSurfaceAvailableFor25Delta,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public VolatilitySkewResult {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }

    public boolean hasValid25DeltaMetrics() {
        return deltaSurfaceAvailableFor25Delta
                && riskReversal25Delta != null
                && butterfly25Delta != null;
    }
}