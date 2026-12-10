package com.marketanalytics.futures.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

public record FuturesBasis(
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal futuresPrice,
        BigDecimal absoluteBasis,
        Double annualizedBasisPercent,
        Double impliedCarryRate,
        Instant marketAsOfTimestamp,
        Instant calculatedAt
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public FuturesBasis {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(futuresPrice, "futuresPrice cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
    }
}