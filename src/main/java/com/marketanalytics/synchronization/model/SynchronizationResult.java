package com.marketanalytics.synchronization.model;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Encapsulates the outcome of a market state synchronization attempt,
 * including exact rejection/degradation diagnostics and the resulting snapshot if usable.
 */
public record SynchronizationResult(
        SynchronizationStatus status,
        Set<SynchronizationFlag> flags,
        Duration measuredSkew,
        Duration maxAllowedSkew,
        SynchronizedMarketSnapshot snapshot,
        String diagnosticMessage
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum SynchronizationStatus {
        SYNCHRONIZED_VALID,
        DEGRADED_PARTIAL,
        REJECTED_MISSING_INPUTS,
        REJECTED_STALE_UNDERLYING,
        REJECTED_STALE_DERIVATIVE,
        REJECTED_EXCESSIVE_SKEW,
        REJECTED_EXPIRY_MISMATCH,
        REJECTED_INSUFFICIENT_CHAIN_COVERAGE,
        REJECTED_INVALID_QUOTE_QUALITY
    }

    public enum SynchronizationFlag {
        SPOT_OPTION_ALIGNED,
        TIMESTAMP_SOURCE_FALLBACK,
        TIMESTAMP_DOMAIN_MISMATCH,
        TIMESTAMP_DOMAIN_UNCOMPARABLE,
        MISSING_TIMESTAMP,
        SPOT_FUTURES_ALIGNED,
        FUTURES_FORWARD_REFERENCE_ATTACHED,
        FUTURES_FORWARD_REFERENCE_UNAVAILABLE_OR_SKEWED,
        UNDERLYING_SPOT_STALE,
        OPTION_QUOTE_STALE,
        FUTURES_QUOTE_STALE,
        SPOT_OPTION_SKEW_EXCEEDED,
        SPOT_FUTURES_SKEW_EXCEEDED,
        OPTION_FUTURES_SKEW_EXCEEDED,
        OPTION_DEPTH_STALE_OR_MISSING,
        OPTION_OI_MISSING,
        INCOMPLETE_STRIKE_PAIRS_PRESENT,
        CHAIN_COVERAGE_BELOW_THRESHOLD,
        LATE_EVENT_RECONCILIATION
    }

    public SynchronizationResult {
        Objects.requireNonNull(status, "status cannot be null");
        flags = flags != null ? Set.copyOf(flags) : Set.of();
    }

    public boolean isUsableForCalculation() {
        return (status == SynchronizationStatus.SYNCHRONIZED_VALID
                || status == SynchronizationStatus.DEGRADED_PARTIAL)
                && snapshot != null;
    }

    public boolean isStrictlyValid() {
        return status == SynchronizationStatus.SYNCHRONIZED_VALID && snapshot != null;
    }

    public Optional<SynchronizedMarketSnapshot> snapshotOptional() {
        return Optional.ofNullable(snapshot);
    }

    public static SynchronizationResult rejected(
            SynchronizationStatus status,
            Set<SynchronizationFlag> flags,
            Duration measuredSkew,
            Duration maxAllowedSkew,
            String message
    ) {
        return new SynchronizationResult(status, flags, measuredSkew, maxAllowedSkew, null, message);
    }

    public List<String> flagNames() {
        return flags.stream().map(Enum::name).sorted().toList();
    }
}