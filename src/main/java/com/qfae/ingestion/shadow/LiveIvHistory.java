package com.qfae.ingestion.shadow;

import com.qfae.volatility.implied.PointInTimeIvHistory;
import java.time.Instant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Bounded live midpoint history. Repricing a selected quote does not admit an additional sample. */
final class LiveIvHistory {
    static final String STORE = "live-option-iv-history-v1";
    static final Policy DEFAULT = new Policy(1800, 64, 5);

    record Policy(int lookbackSeconds, int maxSamples, int minSamples) {
        Policy {
            if (lookbackSeconds < 1 || lookbackSeconds > 86_400 || minSamples < 2
                    || maxSamples < minSamples || maxSamples > 128) throw new IllegalArgumentException("Invalid live IV history policy");
        }
    }

    private static final Duration RECOVERY_GRACE = Duration.ofMinutes(5);
    private static final Comparator<PointInTimeIvHistory.Sample> SAMPLE_ORDER = Comparator
            .comparing(PointInTimeIvHistory.Sample::valuationAt).thenComparing(PointInTimeIvHistory.Sample::valuationIdentity);

    record State(String policyId, Instant marketCut, Instant knowledgeCut, Instant lastObservation, UUID lastSourceId, Instant expiry,
                 List<PointInTimeIvHistory.Sample> samples, Map<UUID, String> rateReferences, Map<UUID, UUID> chainEvents) {
        State(String policyId, Instant marketCut, Instant knowledgeCut, Instant lastObservation, UUID lastSourceId, Instant expiry,
              List<PointInTimeIvHistory.Sample> samples) {
            this(policyId, marketCut, knowledgeCut, lastObservation, lastSourceId, expiry, samples, Map.of(), Map.of());
        }

        State {
            rateReferences = rateReferences == null ? Map.of() : Map.copyOf(rateReferences);
            chainEvents = chainEvents == null ? Map.of() : Map.copyOf(chainEvents);
        }
    }
    record Comparison(String status, Policy policy, UUID valuationId, int sampleCount, Instant firstValuationAt,
                      Instant lastValuationAt, Double rank, Double percentile, String evidenceId,
                      List<UUID> inputValuations, List<String> inputRateReferences, List<UUID> inputChainEvents) {}
    record Update(State state, Comparison comparison) {}

    static Update evaluate(Policy policy, String policyId, State prior, PointInTimeIvHistory.Sample current) {
        return evaluate(policy, policyId, prior, current, null, false);
    }

    static Update evaluate(Policy policy, String policyId, State prior, PointInTimeIvHistory.Sample current,
                           String rateReference, boolean retainedReplay) {
        return evaluate(policy, policyId, prior, current, rateReference, null, retainedReplay);
    }

    static Update evaluate(Policy policy, String policyId, State prior, PointInTimeIvHistory.Sample current,
                           String rateReference, UUID chainEvent, boolean retainedReplay) {
        if (!current.eligible() || current.cohort().premiumSource() != com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.MID) {
            return unavailable("INELIGIBLE", policy, policyId, current);
        }
        if (prior != null && !prior.policyId().equals(policyId)) prior = null;
        if (prior != null && prior.samples().stream().anyMatch(sample ->
                sample.valuationIdentity().equals(current.valuationIdentity()) && !sample.equals(current))) {
            return unavailable("INCONSISTENT_HISTORY", policy, policyId, current);
        }
        if (!retainedReplay && prior != null && (current.valuationAt().isBefore(prior.marketCut())
                || current.knownAt().isBefore(prior.knowledgeCut()) || current.observedAt().isBefore(prior.lastObservation()))) {
            return unavailable("OUT_OF_ORDER", policy, policyId, current);
        }
        var from = current.valuationAt().minusSeconds(policy.lookbackSeconds());
        var samples = new ArrayList<PointInTimeIvHistory.Sample>();
        if (prior != null) {
            prior.samples().stream().filter(s -> current.cohort().equals(s.cohort()) && !s.valuationAt().isBefore(from))
                    .forEach(samples::add);
        }
        var comparison = PointInTimeIvHistory.compare(current, samples, from, current.knownAt(), policy.minSamples());
        var comparisonInputs = samples.stream().filter(s -> s.eligible() && !s.sourceIdentity().equals(current.sourceIdentity())
                && s.valuationAt().isBefore(current.valuationAt()) && !s.knownAt().isAfter(current.knownAt()))
                .sorted(SAMPLE_ORDER).toList();
        if (comparison.status() == PointInTimeIvHistory.Status.INCONSISTENT_HISTORY) {
            return unavailable("INCONSISTENT_HISTORY", policy, policyId, current);
        }
        if (retainedReplay) samples.removeIf(sample -> sample.sourceIdentity().equals(current.sourceIdentity())
                && sample.valuationAt().isAfter(current.valuationAt()));
        boolean repeated = prior != null && (!retainedReplay && prior.lastSourceId().equals(current.sourceIdentity())
                || (retainedReplay ? samples : prior.samples()).stream().anyMatch(s -> s.sourceIdentity().equals(current.sourceIdentity())));
        if (!repeated) samples.add(current);
        if (retainedReplay) samples.sort(SAMPLE_ORDER);
        var references = new java.util.HashMap<UUID, String>();
        var chains = new java.util.HashMap<UUID, UUID>();
        if (prior != null) references.putAll(prior.rateReferences());
        if (prior != null) chains.putAll(prior.chainEvents());
        var inputReferences = comparisonInputs.stream().map(sample -> references.get(sample.sourceIdentity()))
                .filter(java.util.Objects::nonNull).distinct().sorted().toList();
        var inputChains = comparisonInputs.stream().map(sample -> chains.get(sample.sourceIdentity()))
                .filter(java.util.Objects::nonNull).distinct().sorted().toList();
        if (!repeated && rateReference != null) references.put(current.sourceIdentity(), rateReference);
        if (!repeated && chainEvent != null) chains.put(current.sourceIdentity(), chainEvent);
        if (samples.size() > policy.maxSamples()) samples.removeFirst();
        boolean earlierReplay = retainedReplay && prior != null && current.valuationAt().isBefore(prior.marketCut());
        Instant latestKnowledge = prior != null && prior.knowledgeCut().isAfter(current.knownAt())
                ? prior.knowledgeCut() : current.knownAt();
        return new Update(new State(policyId, earlierReplay ? prior.marketCut() : current.valuationAt(), latestKnowledge,
                earlierReplay ? prior.lastObservation() : current.observedAt(),
                earlierReplay ? prior.lastSourceId() : current.sourceIdentity(), current.cohort().expiry(), List.copyOf(samples),
                referencesFor(samples, references), referencesFor(samples, chains)),
                new Comparison(comparison.status().name(), policy, current.valuationIdentity(), comparison.samples(),
                        comparisonInputs.isEmpty() ? null : comparisonInputs.getFirst().valuationAt(),
                        comparisonInputs.isEmpty() ? null : comparisonInputs.getLast().valuationAt(),
                        comparison.rank(), comparison.percentile(),
                        CutIdentity.hash("live-mid-comparison-v3", policyId, policy, current, comparisonInputs, inputReferences, inputChains),
                        comparisonInputs.stream().map(PointInTimeIvHistory.Sample::valuationIdentity).toList(), inputReferences, inputChains));
    }

    /** Unknown pre-upgrade provenance cannot certify that a sample survived a reference correction. */
    static State retainUnaffected(State prior, String withdrawn) {
        return retainUnaffected(prior, withdrawn::equals);
    }

    static State retainUnaffected(State prior, java.util.function.Predicate<String> withdrawn) {
        if (prior == null) return null;
        var samples = prior.samples().stream().filter(sample -> {
            var reference = prior.rateReferences().get(sample.sourceIdentity());
            return reference != null && !withdrawn.test(reference);
        }).toList();
        return retained(prior, samples);
    }

    static State withoutChain(State prior, UUID chainEvent) {
        return retained(prior, prior.samples().stream().filter(sample -> {
            var owner = prior.chainEvents().get(sample.sourceIdentity());
            return owner != null && !chainEvent.equals(owner);
        }).toList());
    }

    private static State retained(State prior, List<PointInTimeIvHistory.Sample> samples) {
        return new State(prior.policyId(), prior.marketCut(), prior.knowledgeCut(), prior.lastObservation(),
                prior.lastSourceId(), prior.expiry(), samples, referencesFor(samples, prior.rateReferences()),
                referencesFor(samples, prior.chainEvents()));
    }

    static State merge(Policy policy, State transferred, State current) {
        if (!current.policyId().equals(transferred.policyId())) return current;
        var samples = new java.util.LinkedHashMap<UUID, PointInTimeIvHistory.Sample>();
        var references = new java.util.HashMap<>(current.rateReferences());
        var chains = new java.util.HashMap<>(current.chainEvents());
        current.samples().forEach(sample -> samples.put(sample.sourceIdentity(), sample));
        for (var sample : transferred.samples()) {
            var present = samples.get(sample.sourceIdentity());
            if (present == null || sample.valuationAt().isBefore(present.valuationAt())) {
                samples.put(sample.sourceIdentity(), sample);
                references.put(sample.sourceIdentity(), transferred.rateReferences().get(sample.sourceIdentity()));
                chains.put(sample.sourceIdentity(), transferred.chainEvents().get(sample.sourceIdentity()));
            }
        }
        var from = current.marketCut().minusSeconds(policy.lookbackSeconds());
        var ordered = samples.values().stream().filter(sample -> !sample.valuationAt().isBefore(from)).sorted(SAMPLE_ORDER).toList();
        var kept = ordered.subList(Math.max(0, ordered.size() - policy.maxSamples()), ordered.size());
        return new State(current.policyId(), current.marketCut(), current.knowledgeCut(), current.lastObservation(),
                current.lastSourceId(), current.expiry(), List.copyOf(kept), referencesFor(kept, references), referencesFor(kept, chains));
    }

    private static <T> Map<UUID, T> referencesFor(List<PointInTimeIvHistory.Sample> samples, Map<UUID, T> references) {
        var filtered = new java.util.HashMap<UUID, T>();
        for (var sample : samples) {
            var reference = references.get(sample.sourceIdentity());
            if (reference != null) filtered.put(sample.sourceIdentity(), reference);
        }
        return Map.copyOf(filtered);
    }

    private static Update unavailable(String status, Policy policy, String policyId, PointInTimeIvHistory.Sample current) {
        return new Update(null, new Comparison(status, policy, current.valuationIdentity(), 0, null, null, null, null,
                CutIdentity.hash("live-mid-comparison-unavailable-v1", status, policyId, policy, current), List.of(), List.of(), List.of()));
    }

    static boolean retired(State state, Policy policy, Instant now) {
        return !now.isBefore(state.expiry().plus(RECOVERY_GRACE))
                || !now.isBefore(state.knowledgeCut().plusSeconds(policy.lookbackSeconds()).plus(RECOVERY_GRACE));
    }

    private LiveIvHistory() {}
}
