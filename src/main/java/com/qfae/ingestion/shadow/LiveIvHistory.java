package com.qfae.ingestion.shadow;

import com.qfae.volatility.implied.PointInTimeIvHistory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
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

    record State(String policyId, Instant marketCut, Instant knowledgeCut, Instant lastObservation, UUID lastSourceId,
                 List<PointInTimeIvHistory.Sample> samples) {}
    record Comparison(String status, Policy policy, UUID valuationId, int sampleCount, Instant firstValuationAt,
                      Instant lastValuationAt, Double rank, Double percentile) {}
    record Update(State state, Comparison comparison) {}

    static Update evaluate(Policy policy, String policyId, State prior, PointInTimeIvHistory.Sample current) {
        if (!current.eligible() || current.cohort().premiumSource() != com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.MID) {
            return new Update(null, new Comparison("INELIGIBLE", policy, current.valuationIdentity(), 0, null, null, null, null));
        }
        if (prior != null && (current.valuationAt().isBefore(prior.marketCut())
                || current.knownAt().isBefore(prior.knowledgeCut()) || current.observedAt().isBefore(prior.lastObservation()))) {
            return new Update(null, new Comparison("OUT_OF_ORDER", policy, current.valuationIdentity(),
                    0, null, null, null, null));
        }
        var from = current.valuationAt().minusSeconds(policy.lookbackSeconds());
        var samples = new ArrayList<PointInTimeIvHistory.Sample>();
        if (prior != null && prior.policyId().equals(policyId)) {
            prior.samples().stream().filter(s -> current.cohort().equals(s.cohort()) && !s.valuationAt().isBefore(from))
                    .forEach(samples::add);
        }
        var comparison = PointInTimeIvHistory.compare(current, samples, from, current.knownAt(), policy.minSamples());
        var comparisonInputs = samples.stream().filter(s -> !s.sourceIdentity().equals(current.sourceIdentity())
                && s.valuationAt().isBefore(current.valuationAt()) && !s.knownAt().isAfter(current.knownAt())).toList();
        boolean repeated = prior != null && prior.policyId().equals(policyId) && (prior.lastSourceId().equals(current.sourceIdentity())
                || prior.samples().stream().anyMatch(s -> s.sourceIdentity().equals(current.sourceIdentity())));
        if (!repeated) samples.add(current);
        if (samples.size() > policy.maxSamples()) samples.removeFirst();
        return new Update(new State(policyId, current.valuationAt(), current.knownAt(), current.observedAt(),
                current.sourceIdentity(), List.copyOf(samples)),
                new Comparison(comparison.status().name(), policy, current.valuationIdentity(), comparison.samples(),
                        comparisonInputs.isEmpty() ? null : comparisonInputs.getFirst().valuationAt(),
                        comparisonInputs.isEmpty() ? null : comparisonInputs.getLast().valuationAt(),
                        comparison.rank(), comparison.percentile()));
    }

    private LiveIvHistory() {}
}
