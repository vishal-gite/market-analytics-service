package com.marketanalytics.synchronization.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable provenance pointer to an individual market observation used inside a synchronized calculation.
 * Guarantees full auditability and reproducibility of every downstream analytical metric.
 */
public record ObservationReference(
        long instrumentToken,
        InstrumentIdentity instrumentIdentity,
        UUID sourceEventId,
        Instant exchangeTimestamp,
        Instant ingressTimestamp,
        Instant effectiveObservationTimestamp,
        long observationSequence,
        BigDecimal observedLastPrice,
        InstrumentQuoteState.SourceTickType sourceTickType,
        InstrumentQuoteState.QuoteQualityStatus quoteQualityStatus
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public ObservationReference {
        Objects.requireNonNull(instrumentIdentity, "instrumentIdentity cannot be null");
        Objects.requireNonNull(ingressTimestamp, "ingressTimestamp cannot be null");
        Objects.requireNonNull(effectiveObservationTimestamp, "effectiveObservationTimestamp cannot be null");
        Objects.requireNonNull(observedLastPrice, "observedLastPrice cannot be null");
        Objects.requireNonNull(sourceTickType, "sourceTickType cannot be null");
        Objects.requireNonNull(quoteQualityStatus, "quoteQualityStatus cannot be null");
    }

    public static ObservationReference fromQuoteState(InstrumentQuoteState quote) {
        Objects.requireNonNull(quote, "quote cannot be null");
        return new ObservationReference(
                quote.instrumentToken(),
                quote.instrumentIdentity(),
                quote.lastProcessedEventId(),
                quote.exchangeTimestamp(),
                quote.ingressTimestamp(),
                quote.effectiveMarketTimestamp(),
                quote.observationSequence(),
                quote.lastPrice(),
                quote.sourceTickType(),
                quote.quoteQualityStatus()
        );
    }

    public static ObservationReference fromUnderlyingState(UnderlyingMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        return fromQuoteState(state.quoteState());
    }

    public static ObservationReference fromOptionState(OptionMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        return fromQuoteState(state.quoteState());
    }

    public static ObservationReference fromFuturesState(FuturesMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        return fromQuoteState(state.quoteState());
    }
}