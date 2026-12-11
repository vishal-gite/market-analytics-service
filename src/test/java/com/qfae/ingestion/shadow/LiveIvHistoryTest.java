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

    private static PointInTimeIvHistory.Sample sample(int quote, int observed, int valued, double iv, PremiumSource basis) {
        var cohort = new PointInTimeIvHistory.Cohort(new UUID(1, 1), new UUID(1, 2), START.plusSeconds(86400),
                PricingModelType.BLACK_SCHOLES_MERTON, basis, "fixture", "formula");
        return new PointInTimeIvHistory.Sample(cohort, new UUID(0, quote), new UUID(0, valued), START.plusSeconds(observed),
                START.plusSeconds(valued), START.plusSeconds(valued), 100, .01,
                new ImpliedVolatilityResult(iv, SolverConvergenceStatus.CONVERGED, 5, 0.0));
    }
}
