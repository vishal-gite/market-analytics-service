package com.marketanalytics.volatility.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

/**
 * Represents the Implied Volatility Term Structure across active expiries [E1, E2, E3, ...]
 * for a given underlying, including front-to-next spreads, annualized slope, and expiry coverage.
 */
public record VolatilityTermStructure(
        String underlyingSymbol,
        BigDecimal spotPrice,
        List<ExpiryTermNode> expiryNodes,
        Double frontToNextExpiryIvSpread,
        Double frontToFarExpiryIvSpread,
        Double annualizedTermStructureSlope,
        Double normalizedFrontToNextSpread,
        TermStructureShape shape,
        int totalListedExpiriesCount,
        int validExpiriesCount,
        int missingExpiriesCount,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum TermStructureShape {
        CONTANGO_UPWARD_SLOPING,
        BACKWARDATION_INVERTED,
        FLAT,
        HUMPED,
        INSUFFICIENT_EXPIRIES
    }

    public record ExpiryTermNode(
            LocalDate expiryDate,
            double timeToExpiryYears,
            double timeToExpiryDays,
            BigDecimal atmStrikePrice,
            Double atmImpliedVolatility,
            Double forwardInterpolatedAtmIv,
            double chainCoverageRatio
    ) implements Serializable {
        public ExpiryTermNode {
            Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        }
    }

    public VolatilityTermStructure {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(shape, "shape cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        expiryNodes = expiryNodes != null ? List.copyOf(expiryNodes) : List.of();
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }
}