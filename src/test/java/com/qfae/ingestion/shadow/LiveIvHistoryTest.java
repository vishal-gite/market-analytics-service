package com.qfae.ingestion.shadow;

import com.qfae.pricing.iv.ImpliedVolatilityResult;
import com.qfae.pricing.iv.SolverConvergenceStatus;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.AlignedOptionValuation.PremiumSource;
import com.qfae.volatility.implied.PointInTimeIvHistory;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LiveIvHistoryTest {
    private static final Instant START = Instant.parse("2026-11-05T09:00:00Z");
    private static final LiveIvHistory.Policy POLICY = new LiveIvHistory.Policy(60, 2, 2);

    @Test
    void repeatedQuoteRestoredHistoryAndAnOlderKnowledgeCut() throws Exception {
        var first = LiveIvHistory.evaluate(POLICY, "policy", null, sample(1, 1, 1, .20, PremiumSource.MID));
        var repriced = LiveIvHistory.evaluate(POLICY, "policy", first.state(), sample(1, 1, 2, .28, PremiumSource.MID));
        assertThat(repriced.state().samples()).hasSize(1);
        var second = LiveIvHistory.evaluate(POLICY, "policy", repriced.state(), sample(2, 3, 3, .30, PremiumSource.MID));
        var restored = ShadowFoundationTest.JSON.readValue(ShadowFoundationTest.JSON.writeValueAsBytes(second.state()),
                LiveIvHistory.State.class);
        var third = LiveIvHistory.evaluate(POLICY, "policy", restored, sample(3, 4, 4, .25, PremiumSource.MID));
        assertThat(third.comparison().status()).isEqualTo("AVAILABLE");
        assertThat(third.comparison().sampleCount()).isEqualTo(2);
        assertThat(third.comparison().percentile()).isEqualTo(.5);
        assertThat(third.comparison()).isEqualTo(LiveIvHistory.evaluate(POLICY, "policy", second.state(),
                sample(3, 4, 4, .25, PremiumSource.MID)).comparison());
        var sparse = LiveIvHistory.evaluate(POLICY, "policy", first.state(), sample(3, 4, 4, .25, PremiumSource.MID));
        assertThat(sparse.comparison().valuationId()).isEqualTo(third.comparison().valuationId());
        assertThat(sparse.comparison().evidenceId()).isNotEqualTo(third.comparison().evidenceId());
        assertThat(third.comparison().inputValuations()).hasSize(2);
        assertThat(third.state().samples()).extracting(PointInTimeIvHistory.Sample::sourceIdentity)
                .containsExactly(new UUID(0, 2), new UUID(0, 3));
        var earlier = LiveIvHistory.evaluate(POLICY, "policy", third.state(), sample(2, 3, 3, .30, PremiumSource.MID));
        assertThat(earlier.comparison().status()).isEqualTo("OUT_OF_ORDER");
        assertThat(earlier.state()).isNull();
        assertThat(LiveIvHistory.retired(third.state(), POLICY, START.plusSeconds(363))).isFalse();
        assertThat(LiveIvHistory.retired(third.state(), POLICY, START.plusSeconds(364))).isTrue();
        assertThat(LiveIvHistory.evaluate(POLICY, "policy", third.state(), sample(4, 5, 5, .30, PremiumSource.BID)).state()).isNull();
    }

    @Test
    void dependencyCorrectionRebuildsPriorOnlyComparisonWithoutDoubleCounting() {
        var policy = new LiveIvHistory.Policy(60, 8, 2);
        var first = LiveIvHistory.evaluate(policy, "policy", null, sample(1, 1, 1, .20, PremiumSource.MID), "old", false);
        var second = LiveIvHistory.evaluate(policy, "policy", first.state(), sample(2, 2, 2, .30, PremiumSource.MID), "valid", false);
        var current = sample(3, 3, 3, .25, PremiumSource.MID);
        var original = LiveIvHistory.evaluate(policy, "policy", second.state(), current, "valid", false);
        assertThat(original.comparison().percentile()).isEqualTo(.5);
        assertThat(original.comparison().rank()).isCloseTo(.5, org.assertj.core.data.Offset.offset(1e-12));

        var filtered = LiveIvHistory.retainUnaffected(original.state(), "old");
        var corrected = withKnowledge(sample(1, 1, 1, .28, PremiumSource.MID), 4);
        var successor = LiveIvHistory.evaluate(policy, "policy", filtered, corrected, "new", true);
        var duplicate = LiveIvHistory.evaluate(policy, "policy", successor.state(), corrected, "new", true);
        assertThat(duplicate.state()).isEqualTo(successor.state());
        var recalculated = LiveIvHistory.evaluate(policy, "policy", successor.state(), withKnowledge(current, 4), "valid", true);
        assertThat(recalculated.comparison().percentile()).isZero();
        assertThat(recalculated.comparison().rank()).isCloseTo(-1.5, org.assertj.core.data.Offset.offset(1e-12));
        assertThat(recalculated.comparison().sampleCount()).isEqualTo(2);
        assertThat(recalculated.comparison().inputValuations()).containsExactly(corrected.valuationIdentity(), new UUID(0, 2));
        assertThat(recalculated.comparison().inputRateReferences()).containsExactly("new", "valid");
        assertThat(recalculated.comparison().evidenceId()).isNotEqualTo(original.comparison().evidenceId());
        assertThat(original.state().samples()).hasSize(3);
        assertThat(original.comparison().inputValuations()).containsExactly(new UUID(0, 1), new UUID(0, 2));
        var conflicting = withKnowledge(sample(1, 1, 1, .29, PremiumSource.MID), 4);
        assertThat(LiveIvHistory.evaluate(policy, "policy", successor.state(), conflicting, "new", true).comparison().status())
                .isEqualTo("INCONSISTENT_HISTORY");
    }

    @Test
    void withdrawingOneCertifiedSourceChainLeavesIndependentSamplesAvailable() {
        var first = new UUID(1, 1);
        var second = new UUID(1, 2);
        var old = LiveIvHistory.evaluate(POLICY, "policy", null, sample(1, 1, 1, .20, PremiumSource.MID),
                "same-reference", first, false);
        var other = LiveIvHistory.evaluate(POLICY, "policy", old.state(), sample(2, 2, 2, .30, PremiumSource.MID),
                "same-reference", second, false);
        var current = sample(3, 3, 3, .25, PremiumSource.MID);
        var original = LiveIvHistory.evaluate(POLICY, "policy", other.state(), current, "same-reference", false);
        assertThat(original.comparison().inputChainEvents()).containsExactly(first, second);
        var surviving = LiveIvHistory.withoutChain(other.state(), first);
        var revised = LiveIvHistory.evaluate(POLICY, "policy", surviving, withKnowledge(current, 4), "same-reference", true);
        assertThat(revised.comparison().status()).isEqualTo("INSUFFICIENT_HISTORY");
        assertThat(revised.comparison().inputChainEvents()).containsExactly(second);
        assertThat(original.comparison().percentile()).isEqualTo(.5);
    }

    @Test
    void conflictingImmutableValuationCannotMutateHistoryAndPoliciesDoNotShareWatermarks() {
        var original = LiveIvHistory.evaluate(POLICY, "policy-a", null, sample(1, 1, 3, .20, PremiumSource.MID));
        var conflict = LiveIvHistory.evaluate(POLICY, "policy-a", original.state(), sample(1, 1, 3, .30, PremiumSource.MID));
        assertThat(conflict.comparison().status()).isEqualTo("INCONSISTENT_HISTORY");
        assertThat(conflict.state()).isNull();
        assertThat(original.state().samples()).containsExactly(sample(1, 1, 3, .20, PremiumSource.MID));

        var independent = LiveIvHistory.evaluate(POLICY, "policy-b", original.state(), sample(2, 1, 2, .25, PremiumSource.MID));
        assertThat(independent.comparison().status()).isEqualTo("INSUFFICIENT_HISTORY");
        assertThat(independent.state().samples()).containsExactly(sample(2, 1, 2, .25, PremiumSource.MID));
    }

    private static PointInTimeIvHistory.Sample withKnowledge(PointInTimeIvHistory.Sample sample, int known) {
        return new PointInTimeIvHistory.Sample(sample.cohort(), sample.sourceIdentity(), new UUID(known, sample.valuationIdentity().getLeastSignificantBits()),
                sample.observedAt(), sample.valuationAt(), START.plusSeconds(known), sample.strike(), sample.timeToExpiry(), sample.inversion());
    }

    private static PointInTimeIvHistory.Sample sample(int quote, int observed, int valued, double iv, PremiumSource basis) {
        var cohort = new PointInTimeIvHistory.Cohort(new UUID(1, 1), new UUID(1, 2), START.plusSeconds(86400),
                PricingModelType.BLACK_SCHOLES_MERTON, basis, "fixture", "formula");
        return new PointInTimeIvHistory.Sample(cohort, new UUID(0, quote), new UUID(0, valued), START.plusSeconds(observed),
                START.plusSeconds(valued), START.plusSeconds(valued), 100, .01,
                new ImpliedVolatilityResult(iv, SolverConvergenceStatus.CONVERGED, 5, 0.0));
    }
}
