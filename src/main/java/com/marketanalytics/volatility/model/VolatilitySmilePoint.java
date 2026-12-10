package com.marketanalytics.volatility.model;

import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents a single strike node on an expiry's Implied Volatility Smile/Surface.
 * Contains strike, moneyness (K/S), log-moneyness ln(K/F), CE/PE IVs, Bid/Ask IVs, and Deltas.
 */
public record VolatilitySmilePoint(
        BigDecimal strikePrice,
        double simpleMoneyness,
        double logMoneyness,
        Double callImpliedVolatility,
        Double putImpliedVolatility,
        Double callBidIv,
        Double callAskIv,
        Double putBidIv,
        Double putAskIv,
        Double callDelta,
        Double putDelta,
        Double otmCompositeImpliedVolatility,
        QuoteQualityStatus callQuoteQuality,
        QuoteQualityStatus putQuoteQuality,
        boolean atmStrike,
        Instant observationTimestamp
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public VolatilitySmilePoint {
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(observationTimestamp, "observationTimestamp cannot be null");
        strikePrice = strikePrice.stripTrailingZeros();
    }

    public boolean hasBothCallAndPutIv() {
        return isValidPositive(callImpliedVolatility) && isValidPositive(putImpliedVolatility);
    }

    public boolean hasAnyValidIv() {
        return isValidPositive(callImpliedVolatility)
                || isValidPositive(putImpliedVolatility)
                || isValidPositive(otmCompositeImpliedVolatility);
    }

    private static boolean isValidPositive(Double val) {
        return val != null && !Double.isNaN(val) && !Double.isInfinite(val) && val > 0.0;
    }
}