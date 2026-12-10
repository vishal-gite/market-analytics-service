package com.marketanalytics.volatility.regime;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.volatility.model.VolatilityRegime;
import com.marketanalytics.volatility.model.VolatilityRegime.RegimeState;
import com.marketanalytics.volatility.regime.RegimeTransitionService.TransitionEvaluation;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Classifies the current market volatility regime using rolling historical percentiles,
 * short-window vs long-window realized volatility ratios, ATM IV changes, and INDIA VIX.
 */
@Component
public class VolatilityRegimeDetector {

    private final VolatilityPercentileCalculator percentileCalculator;
    private final RegimeTransitionService transitionService;
    private final double lowPercentileThreshold;
    private final double highPercentileThreshold;
    private final double expansionRatioThreshold;
    private final double contractionRatioThreshold;

    public VolatilityRegimeDetector(
            VolatilityPercentileCalculator percentileCalculator,
            RegimeTransitionService transitionService,
            @Value("${analytics.volatility.regime.low-percentile-threshold:0.20}") double lowPercentileThreshold,
            @Value("${analytics.volatility.regime.high-percentile-threshold:0.80}") double highPercentileThreshold,
            @Value("${analytics.volatility.regime.expansion-ratio-threshold:1.30}") double expansionRatioThreshold,
            @Value("${analytics.volatility.regime.contraction-ratio-threshold:0.75}") double contractionRatioThreshold
    ) {
        this.percentileCalculator = percentileCalculator;
        this.transitionService = transitionService;
        this.lowPercentileThreshold = Math.clamp(lowPercentileThreshold, 0.05, 0.45);
        this.highPercentileThreshold = Math.clamp(highPercentileThreshold, 0.55, 0.95);
        this.expansionRatioThreshold = Math.max(1.05, expansionRatioThreshold);
        this.contractionRatioThreshold = Math.min(0.95, Math.max(0.20, contractionRatioThreshold));
    }

    public VolatilityRegime detectRegime(
            String underlyingSymbol,
            Double indiaVixAnnualizedDecimal,
            Double shortWindowRv,
            Double longWindowRv,
            Double frontAtmIv,
            Instant marketAsOfTimestamp
    ) {
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        List<String> flags = new ArrayList<>();

        Double rvPercentile = percentileCalculator
                .recordAndComputePercentile(normSymbol + ":RV_LONG", longWindowRv)
                .orElse(null);
        Double ivPercentile = percentileCalculator
                .recordAndComputePercentile(normSymbol + ":ATM_IV", frontAtmIv)
                .orElse(null);
        Double vixPercentile = percentileCalculator
                .recordAndComputePercentile("INDIA_VIX", indiaVixAnnualizedDecimal)
                .orElse(null);
        Double atmIvChange = percentileCalculator
                .computeShortTermChange(normSymbol + ":ATM_IV", 5)
                .orElse(null);

        Double shortToLongRatio = null;
        if (shortWindowRv != null && longWindowRv != null && longWindowRv > 1e-6) {
            shortToLongRatio = shortWindowRv / longWindowRv;
        }

        Double ivMinusRvSpread = null;
        if (frontAtmIv != null && longWindowRv != null) {
            ivMinusRvSpread = frontAtmIv - longWindowRv;
        }

        Double compositePercentile = computeCompositePercentile(rvPercentile, ivPercentile, vixPercentile);

        RegimeState rawCandidate = classifyRawCandidate(
                shortToLongRatio,
                atmIvChange,
                compositePercentile,
                shortWindowRv,
                longWindowRv,
                frontAtmIv,
                flags
        );

        Instant effectiveAsOf = marketAsOfTimestamp != null ? marketAsOfTimestamp : Instant.now();
        TransitionEvaluation transition = transitionService.evaluateTransition(
                normSymbol,
                rawCandidate,
                compositePercentile,
                lowPercentileThreshold,
                highPercentileThreshold,
                effectiveAsOf
        );

        if (transition.suppressedByHysteresis()) {
            flags.add("TRANSITION_SUPPRESSED_BY_HYSTERESIS_CANDIDATE:" + rawCandidate.name());
        }
        if (transition.transitioned()) {
            flags.add("REGIME_TRANSITIONED:" + transition.previousState() + "->" + transition.effectiveState());
        }

        return new VolatilityRegime(
                normSymbol,
                transition.effectiveState(),
                transition.previousState(),
                transition.transitioned(),
                transition.suppressedByHysteresis(),
                indiaVixAnnualizedDecimal,
                shortWindowRv,
                longWindowRv,
                shortToLongRatio,
                frontAtmIv,
                ivMinusRvSpread,
                atmIvChange,
                rvPercentile,
                ivPercentile,
                vixPercentile,
                transition.regimeEnteredAt(),
                effectiveAsOf,
                Instant.now(),
                flags
        );
    }

    private RegimeState classifyRawCandidate(
            Double shortToLongRatio,
            Double atmIvChange,
            Double compositePercentile,
            Double shortWindowRv,
            Double longWindowRv,
            Double frontAtmIv,
            List<String> flags
    ) {
        if (shortWindowRv == null && longWindowRv == null && frontAtmIv == null) {
            flags.add("INSUFFICIENT_VOLATILITY_INPUTS");
            return RegimeState.UNKNOWN;
        }

        // 1. Check rapid expansion / contraction dynamics via short-vs-long RV ratio and IV spike
        if (shortToLongRatio != null) {
            if (shortToLongRatio >= expansionRatioThreshold
                    && (atmIvChange == null || atmIvChange >= 0.0)) {
                flags.add("SHORT_LONG_RV_RATIO_EXPANSION");
                return RegimeState.VOLATILITY_EXPANSION;
            }
            if (shortToLongRatio <= contractionRatioThreshold
                    && (atmIvChange == null || atmIvChange <= 0.0)) {
                flags.add("SHORT_LONG_RV_RATIO_CONTRACTION");
                return RegimeState.VOLATILITY_CONTRACTION;
            }
        }

        // 2. Check rolling historical distribution percentiles
        if (compositePercentile != null) {
            if (compositePercentile >= highPercentileThreshold) {
                flags.add("EMPIRICAL_PERCENTILE_HIGH");
                return RegimeState.HIGH_VOLATILITY;
            }
            if (compositePercentile <= lowPercentileThreshold) {
                flags.add("EMPIRICAL_PERCENTILE_LOW");
                return RegimeState.LOW_VOLATILITY;
            }
            flags.add("EMPIRICAL_PERCENTILE_NORMAL");
            return RegimeState.NORMAL_VOLATILITY;
        }

        flags.add("WARMUP_PERCENTILE_DISTRIBUTION_INSUFFICIENT_SAMPLES");
        return shortToLongRatio != null ? RegimeState.NORMAL_VOLATILITY : RegimeState.UNKNOWN;
    }

    private Double computeCompositePercentile(Double rvPct, Double ivPct, Double vixPct) {
        double sum = 0.0;
        int count = 0;
        if (rvPct != null) {
            sum += rvPct;
            count++;
        }
        if (ivPct != null) {
            sum += ivPct;
            count++;
        }
        if (vixPct != null) {
            sum += vixPct;
            count++;
        }
        return count > 0 ? (sum / (double) count) : null;
    }
}