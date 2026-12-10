package com.marketanalytics.marketstate.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * Market state representation for an exchange-listed index option contract (CE or PE).
 */
public record OptionMarketState(
        long instrumentToken,
        InstrumentIdentity identity,
        OptionContractMetadata contractMetadata,
        InstrumentQuoteState quoteState
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public OptionMarketState {
        Objects.requireNonNull(identity, "identity cannot be null");
        Objects.requireNonNull(contractMetadata, "contractMetadata cannot be null");
        Objects.requireNonNull(quoteState, "quoteState cannot be null");
    }

    public String underlyingSymbol() {
        return contractMetadata.underlyingSymbol();
    }

    public LocalDate expiryDate() {
        return contractMetadata.expiryDate();
    }

    public BigDecimal strikePrice() {
        return contractMetadata.strikePrice();
    }

    public OptionContractMetadata.OptionType optionType() {
        return contractMetadata.optionType();
    }

    public BigDecimal lastPrice() {
        return quoteState.lastPrice();
    }

    public BigDecimal bestBidPrice() {
        return quoteState.bestBidPrice();
    }

    public BigDecimal bestAskPrice() {
        return quoteState.bestAskPrice();
    }

    public BigDecimal midPrice() {
        return quoteState.midPrice();
    }

    public Long openInterest() {
        return quoteState.openInterest();
    }

    public Long openInterestDelta() {
        return quoteState.openInterestDelta();
    }

    public Long cumulativeVolume() {
        return quoteState.cumulativeVolume();
    }

    public Long intervalVolumeDelta() {
        return quoteState.intervalVolumeDelta();
    }

    public Instant exchangeTimestamp() {
        return quoteState.effectiveMarketTimestamp();
    }

    public boolean isFreshAt(Instant evaluationTime, Duration maxAllowedAge) {
        return quoteState.isFreshAt(evaluationTime, maxAllowedAge);
    }
}