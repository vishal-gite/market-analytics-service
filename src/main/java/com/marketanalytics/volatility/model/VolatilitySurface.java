package com.marketanalytics.volatility.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable Implied Volatility Surface for a given underlying and expiry date,
 * containing the strike smile grid, ATM IV metrics, and interpolation helpers.
 */
public record VolatilitySurface(
        UUID surfaceId,
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal referenceForwardPrice,
        double timeToExpiryYears,
        BigDecimal atmStrikePrice,
        Double atmCallIv,
        Double atmPutIv,
        Double atmCompositeIv,
        Double forwardInterpolatedAtmIv,
        List<VolatilitySmilePoint> smilePoints,
        int totalListedStrikes,
        int validIvStrikesCount,
        double surfaceCoverageRatio,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public VolatilitySurface {
        Objects.requireNonNull(surfaceId, "surfaceId cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        smilePoints = smilePoints != null ? List.copyOf(smilePoints) : List.of();
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }

    public boolean hasValidAtmIv() {
        return atmCompositeIv != null
                && !Double.isNaN(atmCompositeIv)
                && !Double.isInfinite(atmCompositeIv)
                && atmCompositeIv > 0.0;
    }

    public Optional<VolatilitySmilePoint> findPointByStrike(BigDecimal strikePrice) {
        if (strikePrice == null) {
            return Optional.empty();
        }
        BigDecimal norm = strikePrice.stripTrailingZeros();
        return smilePoints.stream()
                .filter(p -> p.strikePrice().compareTo(norm) == 0)
                .findFirst();
    }
}