package com.marketanalytics.synchronization.model;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable, time-synchronized market snapshot ready for quantitative calculation
 * (Pricing, Greeks, Futures Basis, Option Chain PCR/MaxPain, and Volatility Surface).
 */
public record SynchronizedMarketSnapshot(
        UUID snapshotId,
        CalculationTargetType targetType,
        String underlyingSymbol,
        LocalDate targetExpiryDate,
        Instant marketAsOfTimestamp,
        Instant sourceEventTimestamp,
        Instant sourceReceivedTimestamp,
        Instant calculatedAt,
        Instant publishedAt,
        Duration observedSkew,
        UnderlyingMarketState underlyingState,
        UnderlyingMarketState indiaVixState,
        OptionMarketState primaryOptionState,
        FuturesMarketState primaryFuturesState,
        List<AlignedStrikePair> alignedOptionChain,
        int totalListedStrikesInChain,
        int completeAlignedStrikePairsCount,
        double chainPairCoverageRatio,
        List<ObservationReference> inputReferences
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum CalculationTargetType {
        IMPLIED_VOLATILITY_AND_GREEKS,
        FUTURES_BASIS_AND_CARRY,
        OPTION_CHAIN_PCR_AND_MAX_PAIN,
        VOLATILITY_SURFACE_AND_SKEW,
        REALIZED_VOLATILITY
    }

    /**
     * Represents a listed strike on an option chain with its corresponding CE and PE contracts
     * from the Instrument Master and their current market states.
     * Never invents missing contracts; if CE or PE is missing, pairComplete is false.
     */
    public record AlignedStrikePair(
            BigDecimal strikePrice,
            OptionContractMetadata callContract,
            OptionContractMetadata putContract,
            OptionMarketState callState,
            OptionMarketState putState,
            boolean callQuoteFresh,
            boolean putQuoteFresh,
            Duration callPutSkew,
            Duration spotOptionMaxSkew
    ) implements Serializable {

        public AlignedStrikePair {
            Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        }

        public boolean hasBothListedContracts() {
            return callContract != null && putContract != null;
        }

        public boolean hasBothLiveStates() {
            return callState != null && putState != null;
        }

        public boolean isPairCompleteAndFresh() {
            return hasBothListedContracts() && hasBothLiveStates() && callQuoteFresh && putQuoteFresh;
        }

        public boolean hasValidOpenInterestOnBothSides() {
            return hasBothLiveStates()
                    && callState.openInterest() != null && callState.openInterest() >= 0L
                    && putState.openInterest() != null && putState.openInterest() >= 0L;
        }
    }

    public SynchronizedMarketSnapshot {
        Objects.requireNonNull(snapshotId, "snapshotId cannot be null");
        Objects.requireNonNull(targetType, "targetType cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(sourceEventTimestamp, "sourceEventTimestamp cannot be null");
        Objects.requireNonNull(sourceReceivedTimestamp, "sourceReceivedTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        Objects.requireNonNull(observedSkew, "observedSkew cannot be null");

        alignedOptionChain = alignedOptionChain != null ? List.copyOf(alignedOptionChain) : List.of();
        inputReferences = inputReferences != null ? List.copyOf(inputReferences) : List.of();
    }

    /**
     * Returns a copy of this snapshot stamped with the final downstream publication timestamp.
     */
    public SynchronizedMarketSnapshot withPublishedAt(Instant publicationTime) {
        return new SynchronizedMarketSnapshot(
                this.snapshotId,
                this.targetType,
                this.underlyingSymbol,
                this.targetExpiryDate,
                this.marketAsOfTimestamp,
                this.sourceEventTimestamp,
                this.sourceReceivedTimestamp,
                this.calculatedAt,
                publicationTime,
                this.observedSkew,
                this.underlyingState,
                this.indiaVixState,
                this.primaryOptionState,
                this.primaryFuturesState,
                this.alignedOptionChain,
                this.totalListedStrikesInChain,
                this.completeAlignedStrikePairsCount,
                this.chainPairCoverageRatio,
                this.inputReferences
        );
    }

    public List<UUID> extractSourceEventIds() {
        return inputReferences.stream()
                .map(ObservationReference::sourceEventId)
                .filter(Objects::nonNull)
                .distinct()
                .toList();
    }

    public Optional<BigDecimal> underlyingSpotPrice() {
        return underlyingState != null ? Optional.ofNullable(underlyingState.spotPrice()) : Optional.empty();
    }
}