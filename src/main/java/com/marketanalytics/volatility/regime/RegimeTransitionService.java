package com.marketanalytics.volatility.regime;

import com.marketanalytics.volatility.model.VolatilityRegime.RegimeState;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages stateful volatility regime transitions with hysteresis confirmation counters
 * to prevent rapid state flickering near percentile or ratio thresholds.
 */
@Service
public class RegimeTransitionService {

    public record TransitionEvaluation(
            RegimeState effectiveState,
            RegimeState previousState,
            boolean transitioned,
            boolean suppressedByHysteresis,
            Instant regimeEnteredAt
    ) {}

    private record UnderlyingRegimeTracker(
            RegimeState activeState,
            Instant enteredAt,
            RegimeState candidatePendingState,
            int consecutiveCandidateConfirmations
    ) {}

    private final int requiredConsecutiveConfirmations;
    private final double hysteresisDeadbandPercentile;
    private final ConcurrentHashMap<String, UnderlyingRegimeTracker> trackers = new ConcurrentHashMap<>();

    public RegimeTransitionService(
            @Value("${analytics.volatility.regime.confirmation-steps:3}") int requiredConsecutiveConfirmations,
            @Value("${analytics.volatility.regime.hysteresis-deadband:0.05}") double hysteresisDeadbandPercentile
    ) {
        this.requiredConsecutiveConfirmations = Math.max(1, requiredConsecutiveConfirmations);
        this.hysteresisDeadbandPercentile = Math.clamp(hysteresisDeadbandPercentile, 0.01, 0.15);
    }

    public TransitionEvaluation evaluateTransition(
            String underlyingSymbol,
            RegimeState rawCandidateState,
            Double compositePercentile,
            double lowPercentileThreshold,
            double highPercentileThreshold,
            Instant observationTimestamp
    ) {
        Instant effectiveNow = observationTimestamp != null ? observationTimestamp : Instant.now();
        String key = underlyingSymbol.trim().toUpperCase();

        UnderlyingRegimeTracker current = trackers.get(key);
        if (current == null || current.activeState() == RegimeState.UNKNOWN) {
            UnderlyingRegimeTracker initialized = new UnderlyingRegimeTracker(
                    rawCandidateState, effectiveNow, rawCandidateState, 1
            );
            trackers.put(key, initialized);
            return new TransitionEvaluation(
                    rawCandidateState,
                    RegimeState.UNKNOWN,
                    rawCandidateState != RegimeState.UNKNOWN,
                    false,
                    effectiveNow
            );
        }

        RegimeState active = current.activeState();
        if (rawCandidateState == active || rawCandidateState == RegimeState.UNKNOWN) {
            trackers.put(key, new UnderlyingRegimeTracker(active, current.enteredAt(), active, 0));
            return new TransitionEvaluation(active, active, false, false, current.enteredAt());
        }

        // Check percentile deadband hysteresis when exiting HIGH_VOLATILITY or LOW_VOLATILITY
        if (compositePercentile != null) {
            if (active == RegimeState.HIGH_VOLATILITY
                    && rawCandidateState == RegimeState.NORMAL_VOLATILITY
                    && compositePercentile > (highPercentileThreshold - hysteresisDeadbandPercentile)) {
                return new TransitionEvaluation(active, active, false, true, current.enteredAt());
            }
            if (active == RegimeState.LOW_VOLATILITY
                    && rawCandidateState == RegimeState.NORMAL_VOLATILITY
                    && compositePercentile < (lowPercentileThreshold + hysteresisDeadbandPercentile)) {
                return new TransitionEvaluation(active, active, false, true, current.enteredAt());
            }
        }

        int nextCount = (current.candidatePendingState() == rawCandidateState)
                ? current.consecutiveCandidateConfirmations() + 1
                : 1;

        if (nextCount >= requiredConsecutiveConfirmations) {
            UnderlyingRegimeTracker transitioned = new UnderlyingRegimeTracker(
                    rawCandidateState, effectiveNow, rawCandidateState, 0
            );
            trackers.put(key, transitioned);
            return new TransitionEvaluation(rawCandidateState, active, true, false, effectiveNow);
        }

        trackers.put(key, new UnderlyingRegimeTracker(
                active, current.enteredAt(), rawCandidateState, nextCount
        ));
        return new TransitionEvaluation(active, active, false, true, current.enteredAt());
    }

    public double getHysteresisDeadbandPercentile() {
        return hysteresisDeadbandPercentile;
    }
}