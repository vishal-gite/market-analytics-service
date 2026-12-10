package com.marketanalytics.pricing.model;

import com.marketanalytics.instrument.model.OptionContractMetadata;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;

public record PricingInput(
        long instrumentToken,
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal forwardPrice,
        BigDecimal strikePrice,
        BigDecimal marketPrice,
        BigDecimal bidPrice,
        BigDecimal askPrice,
        OptionContractMetadata.OptionType optionType,
        double timeToExpiryYears,
        double riskFreeRate,
        double dividendYield,
        BigDecimal tickSize,
        String priceSource
) {
    public PricingInput {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(marketPrice, "marketPrice cannot be null");
        Objects.requireNonNull(optionType, "optionType cannot be null");
        Objects.requireNonNull(priceSource, "priceSource cannot be null");

        if (timeToExpiryYears < 0.0) {
            throw new IllegalArgumentException("timeToExpiryYears cannot be negative: " + timeToExpiryYears);
        }
        if (spotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("spotPrice must be strictly positive: " + spotPrice);
        }
        if (strikePrice.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("strikePrice must be strictly positive: " + strikePrice);
        }
        if (marketPrice.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("marketPrice cannot be negative: " + marketPrice);
        }
    }

    public boolean isCall() {
        return optionType == OptionContractMetadata.OptionType.CE;
    }

    public boolean isPut() {
        return optionType == OptionContractMetadata.OptionType.PE;
    }
}