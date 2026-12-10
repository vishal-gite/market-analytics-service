package com.marketanalytics.volatility.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * Validated implied volatility and Greek observation for a single option contract (CE or PE)
 * used as a building block for the Implied Volatility Surface, Skew, and Term Structure.
 */
public record ImpliedVolatilityObservation(
        long instrumentToken,
        InstrumentIdentity instrumentIdentity,
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionType optionType,
        BigDecimal spotPrice,
        BigDecimal forwardPrice,
        BigDecimal marketPrice,
        BigDecimal bidPrice,
        BigDecimal askPrice,
        String priceSource,
        Double impliedVolatility,
        Double bidImpliedVolatility,
        Double askImpliedVolatility,
        Double delta,
        Double gamma,
        Double vegaPerIvPoint,
        Double thetaPerDay,
        double timeToExpiryYears,
        boolean solverConverged,
        QuoteQualityStatus quoteQualityStatus,
        Instant exchangeTimestamp,
        Instant calculatedAt
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public ImpliedVolatilityObservation {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(optionType, "optionType cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(quoteQualityStatus, "quoteQualityStatus cannot be null");
        Objects.requireNonNull(exchangeTimestamp, "exchangeTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        strikePrice = strikePrice.stripTrailingZeros();
    }

    public boolean hasUsableIv() {
        return solverConverged
                && impliedVolatility != null
                && !Double.isNaN(impliedVolatility)
                && !Double.isInfinite(impliedVolatility)
                && impliedVolatility > 0.0
                && quoteQualityStatus != QuoteQualityStatus.CROSSED_BOOK
                && quoteQualityStatus != QuoteQualityStatus.INVALID
                && quoteQualityStatus != QuoteQualityStatus.STALE;
    }

    public boolean hasUsableDelta() {
        return hasUsableIv()
                && delta != null
                && !Double.isNaN(delta)
                && !Double.isInfinite(delta);
    }
}