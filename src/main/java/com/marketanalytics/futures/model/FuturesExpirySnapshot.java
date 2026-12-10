package com.marketanalytics.futures.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

public record FuturesExpirySnapshot(
        String underlyingSymbol,
        LocalDate nearExpiryDate,
        LocalDate nextExpiryDate,
        BigDecimal calendarSpreadNextMinusNear,
        List<FuturesAnalytics> activeFuturesCurve,
        Instant marketAsOfTimestamp,
        Instant calculatedAt
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public FuturesExpirySnapshot {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        activeFuturesCurve = activeFuturesCurve != null ? List.copyOf(activeFuturesCurve) : List.of();
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
    }
}