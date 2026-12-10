package com.marketanalytics.optionchain.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Top-level immutable Option Chain Snapshot for a single underlying and expiry.
 * Contains strike-by-strike paired analytics, expiry-level PCR/OI/MaxPain summaries,
 * completeness diagnostics, and 5-timestamp traceability.
 */
public record OptionChainSnapshot(
        UUID snapshotId,
        String underlyingSymbol,
        LocalDate expiryDate,
        UUID instrumentMasterVersionId,
        BigDecimal spotPrice,
        BigDecimal referenceForwardPrice,
        ExpiryAnalytics expiryAnalytics,
        List<StrikeAnalytics> strikes,
        ChainCompleteness completeness,
        List<UUID> sourceEventIds,
        Instant marketAsOfTimestamp,
        Instant sourceEventTimestamp,
        Instant sourceReceivedTimestamp,
        Instant calculatedAt,
        Instant publishedAt
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public OptionChainSnapshot {
        Objects.requireNonNull(snapshotId, "snapshotId cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(expiryAnalytics, "expiryAnalytics cannot be null");
        Objects.requireNonNull(completeness, "completeness cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(sourceEventTimestamp, "sourceEventTimestamp cannot be null");
        Objects.requireNonNull(sourceReceivedTimestamp, "sourceReceivedTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");

        strikes = strikes != null ? List.copyOf(strikes) : List.of();
        sourceEventIds = sourceEventIds != null ? List.copyOf(sourceEventIds) : List.of();
    }

    public OptionChainSnapshot withPublishedAt(Instant publicationTimestamp) {
        return new OptionChainSnapshot(
                this.snapshotId,
                this.underlyingSymbol,
                this.expiryDate,
                this.instrumentMasterVersionId,
                this.spotPrice,
                this.referenceForwardPrice,
                this.expiryAnalytics,
                this.strikes,
                this.completeness,
                this.sourceEventIds,
                this.marketAsOfTimestamp,
                this.sourceEventTimestamp,
                this.sourceReceivedTimestamp,
                this.calculatedAt,
                publicationTimestamp
        );
    }

    public Optional<StrikeAnalytics> findStrike(BigDecimal strikePrice) {
        if (strikePrice == null) {
            return Optional.empty();
        }
        BigDecimal norm = strikePrice.stripTrailingZeros();
        return strikes.stream()
                .filter(s -> s.strikePrice().compareTo(norm) == 0)
                .findFirst();
    }
}