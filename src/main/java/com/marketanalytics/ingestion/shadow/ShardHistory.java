package com.marketanalytics.ingestion.shadow;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

/** Immutable, bounded history for a single shard-local instrument and its received context. */
public record ShardHistory(List<CanonicalObservation> observations) {
    static final Comparator<CanonicalObservation> ORDER = Comparator
            .comparing((CanonicalObservation observation) -> observation.clocks().marketAt())
            .thenComparing(observation -> observation.clocks().upstreamPublishedAt())
            .thenComparing(observation -> observation.source().topic())
            .thenComparingInt(observation -> observation.source().partition())
            .thenComparingLong(observation -> observation.source().offset());

    public ShardHistory {
        observations = List.copyOf(observations);
    }

    public record Selection(CanonicalObservation observation, Reason reason, Duration age) {}
    public record Alignment(Selection left, Selection right, Duration skew, Reason reason) {}

    public Selection select(UUID instrument, Instant marketCut, Instant knownCut, Duration maxAge) {
        var candidate = observations.stream().filter(observation -> observation.quality().eligible()
                && observation.instrument().canonicalId().equals(instrument)
                && !observation.clocks().marketAt().isAfter(marketCut)
                && !observation.clocks().knownAt().isAfter(knownCut)).max(ORDER);
        if (candidate.isEmpty()) {
            return new Selection(null, Reason.MISSING_REFERENCE, null);
        }
        var selected = candidate.orElseThrow();
        var age = Duration.between(selected.clocks().marketAt(), marketCut);
        return new Selection(selected, age.compareTo(maxAge) <= 0 ? Reason.ACCEPTED : Reason.STALE_INPUT, age);
    }

    public static Alignment align(Selection left, Selection right, Duration maxSkew) {
        if (left.reason() != Reason.ACCEPTED || right.reason() != Reason.ACCEPTED) {
            return new Alignment(left, right, null, left.reason() == Reason.ACCEPTED ? right.reason() : left.reason());
        }
        var a = left.observation();
        var b = right.observation();
        if (a.clocks().source() != b.clocks().source()
                || !a.quality().referenceGeneration().equals(b.quality().referenceGeneration())) {
            return new Alignment(left, right, null, Reason.INCOMPATIBLE_CLOCKS);
        }
        Duration skew = Duration.between(a.clocks().marketAt(), b.clocks().marketAt()).abs();
        return new Alignment(left, right, skew, skew.compareTo(maxSkew) <= 0 ? Reason.ACCEPTED : Reason.EXCESSIVE_SKEW);
    }

    /** Aligns an option with its canonical spot or same-maturity observed future. */
    public static Alignment alignOption(Selection option, Selection context, Duration maxSkew) {
        Alignment aligned = align(option, context, maxSkew);
        if (aligned.reason() != Reason.ACCEPTED) {
            return aligned;
        }
        Binding contract = option.observation().instrument();
        Binding underlying = context.observation().instrument();
        boolean match = contract.product() == Product.OPTION
                && contract.underlyingId().equals(underlying.underlyingId())
                && (underlying.product() == Product.SPOT
                        && contract.underlyingId().equals(underlying.canonicalId())
                    || underlying.product() == Product.FUTURE && contract.expiry().equals(underlying.expiry()));
        return match ? aligned : new Alignment(option, context, aligned.skew(), Reason.IDENTITY_CONFLICT);
    }
}
