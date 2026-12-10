package com.marketanalytics.synchronization.freshness;

import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Evaluates observation freshness (age against reference valuation timestamp)
 * and inter-instrument timestamp skew against StaleObservationPolicy thresholds.
 */
@Component
public class DataFreshnessEvaluator {

    public record FreshnessCheckResult(
            boolean fresh,
            Instant observationTimestamp,
            Instant referenceEvaluationTime,
            Duration age,
            Duration maxAllowedAge,
            String reason
    ) {}

    private final StaleObservationPolicy policy;

    public DataFreshnessEvaluator(StaleObservationPolicy policy) {
        this.policy = policy;
    }

    public FreshnessCheckResult evaluateUnderlyingSpot(UnderlyingMarketState state, Instant referenceTime) {
        if (state == null || state.quoteState() == null) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxUnderlyingSpotAge(), "Underlying state is null");
        }
        return evaluateQuoteAge(state.quoteState(), referenceTime, policy.getMaxUnderlyingSpotAge(), "Underlying spot");
    }

    public FreshnessCheckResult evaluateOptionQuote(OptionMarketState state, Instant referenceTime) {
        if (state == null || state.quoteState() == null) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxOptionQuoteAge(), "Option state is null");
        }
        return evaluateQuoteAge(state.quoteState(), referenceTime, policy.getMaxOptionQuoteAge(), "Option quote");
    }

    public FreshnessCheckResult evaluateOptionChainMember(OptionMarketState state, Instant referenceTime) {
        if (state == null || state.quoteState() == null) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxChainMemberAge(), "Option chain member state is null");
        }
        return evaluateQuoteAge(state.quoteState(), referenceTime, policy.getMaxChainMemberAge(), "Option chain member");
    }

    public FreshnessCheckResult evaluateOptionDepth(OptionMarketState state, Instant referenceTime) {
        if (state == null || state.quoteState() == null || !state.quoteState().hasOrderBookDepth()) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxOptionDepthAge(), "Order book depth is missing");
        }
        Instant depthTime = state.quoteState().lastValidDepthTimestamp();
        if (depthTime == null) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxOptionDepthAge(), "Depth timestamp is null");
        }
        Instant effectiveRef = referenceTime != null ? referenceTime : state.quoteState().effectiveMarketTimestamp();
        Duration age = Duration.between(depthTime, effectiveRef);
        boolean isFresh = !age.isNegative() && age.compareTo(policy.getMaxOptionDepthAge()) <= 0;
        String msg = isFresh
                ? "Option depth is fresh"
                : age.isNegative()
                    ? "Option depth timestamp is in the future"
                    : "Option depth age (" + age.toMillis() + "ms) exceeds maxAllowed (" + policy.getMaxOptionDepthAge().toMillis() + "ms)";
        return new FreshnessCheckResult(isFresh, depthTime, effectiveRef, age, policy.getMaxOptionDepthAge(), msg);
    }

    public FreshnessCheckResult evaluateFuturesQuote(FuturesMarketState state, Instant referenceTime) {
        if (state == null || state.quoteState() == null) {
            return new FreshnessCheckResult(false, null, referenceTime, Duration.ZERO, policy.getMaxFuturesQuoteAge(), "Futures state is null");
        }
        return evaluateQuoteAge(state.quoteState(), referenceTime, policy.getMaxFuturesQuoteAge(), "Futures quote");
    }

    private FreshnessCheckResult evaluateQuoteAge(
            InstrumentQuoteState quote,
            Instant referenceTime,
            Duration maxAllowedAge,
            String label
    ) {
        Instant obsTime = quote.effectiveMarketTimestamp();
        Instant effectiveRef = referenceTime != null ? referenceTime : quote.ingressTimestamp();
        Duration age = Duration.between(obsTime, effectiveRef);
        boolean isFresh = !age.isNegative()
                && age.compareTo(maxAllowedAge) <= 0
                && quote.quoteQualityStatus() != InstrumentQuoteState.QuoteQualityStatus.STALE
                && quote.quoteQualityStatus() != InstrumentQuoteState.QuoteQualityStatus.INVALID;

        String msg = isFresh
                ? label + " is fresh (age=" + age.toMillis() + "ms)"
                : age.isNegative()
                    ? label + " timestamp is in the future"
                    : label + " is stale or invalid (age=" + age.toMillis() + "ms, maxAllowed=" + maxAllowedAge.toMillis() + "ms, status=" + quote.quoteQualityStatus() + ")";

        return new FreshnessCheckResult(isFresh, obsTime, effectiveRef, age, maxAllowedAge, msg);
    }

    /**
     * Computes absolute timestamp difference |t1 - t2| between two market observations.
     */
    public Duration computeAbsoluteSkew(Instant timestampA, Instant timestampB) {
        if (timestampA == null || timestampB == null) {
            return Duration.ofDays(365);
        }
        Duration diff = Duration.between(timestampA, timestampB);
        return diff.isNegative() ? diff.negated() : diff;
    }

    public boolean isSkewWithinTolerance(Instant timestampA, Instant timestampB, Duration maxAllowedSkew) {
        if (timestampA == null || timestampB == null || maxAllowedSkew == null) {
            return false;
        }
        return computeAbsoluteSkew(timestampA, timestampB).compareTo(maxAllowedSkew) <= 0;
    }

    public StaleObservationPolicy getPolicy() {
        return policy;
    }
}