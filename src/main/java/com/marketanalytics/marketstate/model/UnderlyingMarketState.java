package com.marketanalytics.marketstate.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.UnderlyingMetadata;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Market state representation for an underlying spot index or volatility index (NIFTY, BANKNIFTY, INDIA VIX).
 */
public record UnderlyingMarketState(
        long instrumentToken,
        InstrumentIdentity identity,
        String underlyingSymbol,
        String tradingSymbol,
        UnderlyingMetadata metadata,
        InstrumentQuoteState quoteState,
        BigDecimal spotPrice,
        BigDecimal previousSpotPrice,
        BigDecimal sessionOpenPrice,
        BigDecimal sessionHighPrice,
        BigDecimal sessionLowPrice,
        BigDecimal previousSessionClosePrice,
        boolean volatilityIndex
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public UnderlyingMarketState {
        Objects.requireNonNull(identity, "identity cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(quoteState, "quoteState cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
    }

    public Instant exchangeTimestamp() {
        return quoteState.effectiveMarketTimestamp();
    }

    public Instant ingressTimestamp() {
        return quoteState.ingressTimestamp();
    }

    public InstrumentQuoteState.QuoteQualityStatus qualityStatus() {
        return quoteState.quoteQualityStatus();
    }

    public boolean isFreshAt(Instant evaluationTime, Duration maxAllowedAge) {
        return quoteState.isFreshAt(evaluationTime, maxAllowedAge);
    }
}