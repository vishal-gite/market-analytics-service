package com.marketanalytics.greeks.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Complete result of a Greeks calculation, pairing the computed OptionGreeks (or null if invalid/expired)
 * with explicit quality status, diagnostic flags, and 5-timestamp provenance.
 */
public record GreeksCalculationResult(
        long instrumentToken,
        GreeksCalculationStatus status,
        OptionGreeks greeks,
        GreeksInput input,
        List<String> validationFlags,
        Instant marketAsOfTimestamp,
        Instant sourceEventTimestamp,
        Instant sourceReceivedTimestamp,
        Instant calculatedAt,
        Instant publishedAt,
        String diagnosticMessage
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum GreeksCalculationStatus {
        VALID,
        NEAR_EXPIRY_PROVISIONAL,
        EXPIRED_AT_MATURITY,
        MISSING_VALID_IV,
        INVALID_DOMAIN_BOUNDS,
        INVALID_INPUT
    }

    public GreeksCalculationResult {
        Objects.requireNonNull(status, "status cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        validationFlags = validationFlags != null ? List.copyOf(validationFlags) : List.of();
    }

    public boolean isValid() {
        return (status == GreeksCalculationStatus.VALID || status == GreeksCalculationStatus.NEAR_EXPIRY_PROVISIONAL)
                && greeks != null;
    }

    public Optional<OptionGreeks> greeksOptional() {
        return Optional.ofNullable(greeks);
    }

    public GreeksCalculationResult withPublishedAt(Instant publicationTimestamp) {
        return new GreeksCalculationResult(
                this.instrumentToken,
                this.status,
                this.greeks,
                this.input,
                this.validationFlags,
                this.marketAsOfTimestamp,
                this.sourceEventTimestamp,
                this.sourceReceivedTimestamp,
                this.calculatedAt,
                publicationTimestamp,
                this.diagnosticMessage
        );
    }

    public static GreeksCalculationResult rejected(
            long instrumentToken,
            GreeksCalculationStatus status,
            GreeksInput input,
            List<String> flags,
            Instant marketAsOfTimestamp,
            Instant sourceEventTimestamp,
            Instant sourceReceivedTimestamp,
            String reason
    ) {
        Instant now = Instant.now();
        return new GreeksCalculationResult(
                instrumentToken,
                status,
                null,
                input,
                flags,
                marketAsOfTimestamp != null ? marketAsOfTimestamp : now,
                sourceEventTimestamp != null ? sourceEventTimestamp : now,
                sourceReceivedTimestamp != null ? sourceReceivedTimestamp : now,
                now,
                null,
                reason
        );
    }
}