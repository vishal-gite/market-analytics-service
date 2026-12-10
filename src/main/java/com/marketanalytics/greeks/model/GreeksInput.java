package com.marketanalytics.greeks.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * Validated, immutable input specification for the Greeks Engine.
 * Guarantees that Greeks are computed under the exact same parameters and timestamps as Pricing/IV.
 */
public record GreeksInput(
        long instrumentToken,
        InstrumentIdentity instrumentIdentity,
        String underlyingSymbol,
        LocalDate expiryDate,
        OptionType optionType,
        BigDecimal spotPrice,
        BigDecimal forwardPrice,
        BigDecimal strikePrice,
        double timeToExpiryYears,
        double riskFreeRate,
        double dividendYield,
        double impliedVolatility,
        String ivPriceSource,
        PricingModelType pricingModelType,
        GreeksConvention convention,
        Instant marketAsOfTimestamp,
        Instant sourceEventTimestamp,
        Instant sourceReceivedTimestamp
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public GreeksInput {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(optionType, "optionType cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(ivPriceSource, "ivPriceSource cannot be null");
        Objects.requireNonNull(pricingModelType, "pricingModelType cannot be null");
        Objects.requireNonNull(convention, "convention cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(sourceEventTimestamp, "sourceEventTimestamp cannot be null");
        Objects.requireNonNull(sourceReceivedTimestamp, "sourceReceivedTimestamp cannot be null");
    }

    public static GreeksInput fromPricing(
            PricingInput pricingInput,
            InstrumentIdentity identity,
            double convergedIv,
            PricingModelType modelType,
            GreeksConvention convention,
            Instant marketAsOfTimestamp,
            Instant sourceEventTimestamp,
            Instant sourceReceivedTimestamp
    ) {
        Objects.requireNonNull(pricingInput, "pricingInput cannot be null");
        return new GreeksInput(
                pricingInput.instrumentToken(),
                identity,
                pricingInput.underlyingSymbol(),
                pricingInput.expiryDate(),
                pricingInput.optionType(),
                pricingInput.spotPrice(),
                pricingInput.forwardPrice(),
                pricingInput.strikePrice(),
                pricingInput.timeToExpiryYears(),
                pricingInput.riskFreeRate(),
                pricingInput.dividendYield(),
                convergedIv,
                pricingInput.priceSource(),
                modelType != null ? modelType : PricingModelType.BLACK_SCHOLES_MERTON,
                convention != null ? convention : GreeksConvention.standardIndianIndexConvention(),
                marketAsOfTimestamp,
                sourceEventTimestamp,
                sourceReceivedTimestamp
        );
    }

    public boolean isCall() {
        return optionType == OptionType.CE;
    }

    public boolean isPut() {
        return optionType == OptionType.PE;
    }
}