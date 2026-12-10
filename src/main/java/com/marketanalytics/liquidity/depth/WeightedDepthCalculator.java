package com.marketanalytics.liquidity.depth;

import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Computes 5-level distance-weighted Bid and Ask depth (Section 12.4):
 * WeightedBidDepth = sum_{i=1..5} (w_i * BidQty_i)
 * WeightedAskDepth = sum_{i=1..5} (w_i * AskQty_i)
 * Weights are configurable and explicitly documented in every output DepthMetrics.
 */
@Component
public class WeightedDepthCalculator {

    public record WeightedDepthResult(
            Double weightedBidDepth,
            Double weightedAskDepth,
            List<Double> appliedWeights
    ) {}

    private final List<Double> configuredWeights;

    public WeightedDepthCalculator(
            @Value("${analytics.liquidity.depth-weights:0.40,0.25,0.15,0.12,0.08}") List<Double> rawWeights
    ) {
        this.configuredWeights = normalizeAndValidateWeights(rawWeights);
    }

    public WeightedDepthResult calculate(List<DepthLevel> bidLevels, List<DepthLevel> askLevels) {
        if ((bidLevels == null || bidLevels.isEmpty()) && (askLevels == null || askLevels.isEmpty())) {
            return new WeightedDepthResult(null, null, configuredWeights);
        }

        Double weightedBid = computeSideWeightedDepth(bidLevels);
        Double weightedAsk = computeSideWeightedDepth(askLevels);

        return new WeightedDepthResult(weightedBid, weightedAsk, configuredWeights);
    }

    private Double computeSideWeightedDepth(List<DepthLevel> levels) {
        if (levels == null || levels.isEmpty()) {
            return null;
        }
        int limit = Math.min(5, Math.min(levels.size(), configuredWeights.size()));
        double weightedSum = 0.0;
        for (int i = 0; i < limit; i++) {
            DepthLevel lvl = levels.get(i);
            if (lvl != null && lvl.isPopulated()) {
                weightedSum += configuredWeights.get(i) * (double) lvl.quantity();
            }
        }
        return weightedSum;
    }

    public List<Double> getConfiguredWeights() {
        return configuredWeights;
    }

    private static List<Double> normalizeAndValidateWeights(List<Double> candidate) {
        if (candidate == null || candidate.size() != 5) {
            return List.of(0.40, 0.25, 0.15, 0.12, 0.08);
        }
        List<Double> cleaned = new ArrayList<>(5);
        for (Double w : candidate) {
            if (w == null || Double.isNaN(w) || Double.isInfinite(w) || w < 0.0) {
                return List.of(0.40, 0.25, 0.15, 0.12, 0.08);
            }
            cleaned.add(w);
        }
        return List.copyOf(cleaned);
    }
}