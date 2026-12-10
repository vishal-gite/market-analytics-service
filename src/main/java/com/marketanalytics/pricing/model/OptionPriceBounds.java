package com.marketanalytics.pricing.model;

import java.math.BigDecimal;
import java.util.Objects;

public record OptionPriceBounds(
        BigDecimal lowerBound,
        BigDecimal upperBound,
        BigDecimal intrinsicValue
) {
    public OptionPriceBounds {
        Objects.requireNonNull(lowerBound, "lowerBound cannot be null");
        Objects.requireNonNull(upperBound, "upperBound cannot be null");
        Objects.requireNonNull(intrinsicValue, "intrinsicValue cannot be null");
    }

    public boolean isPriceWithinBounds(BigDecimal marketPrice) {
        if (marketPrice == null) {
            return false;
        }
        return marketPrice.compareTo(lowerBound) >= 0 && marketPrice.compareTo(upperBound) <= 0;
    }
}