package com.marketanalytics.futures.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

public record FuturesAnalytics(
        long instrumentToken,
        String tradingSymbol,
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal lastPrice,
        Long openInterest,
        Long openInterestDelta,
        Long cumulativeVolume,
        Long intervalVolumeDelta,
        FuturesBasis basisMetrics,
        FuturesQuality quality,
        Instant marketAsOfTimestamp,
        Instant calculatedAt
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public FuturesAnalytics {
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
        Objects.requireNonNull(quality, "quality cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
    }
}