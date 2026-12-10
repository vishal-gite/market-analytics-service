package com.marketanalytics.liquidity.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;

/**
 * Immutable representation of 5-level Order Book Depth, Weighted Depth, Order Book Imbalance,
 * and Microprice metrics (Sections 12.3, 12.4 & 12.5).
 * Note: Microprice is an analytical order-pressure estimate, NOT an executable market price.
 */
public record DepthMetrics(
        Integer bestBidQuantity,
        Integer bestAskQuantity,
        Integer bestBidOrderCount,
        Integer bestAskOrderCount,
        Long fiveLevelBidQuantity,
        Long fiveLevelAskQuantity,
        Integer fiveLevelBidOrderCount,
        Integer fiveLevelAskOrderCount,
        int populatedBidLevelsCount,
        int populatedAskLevelsCount,
        Double bestLevelImbalance,
        Double fiveLevelImbalance,
        Double weightedBidDepth,
        Double weightedAskDepth,
        Double weightedDepthImbalance,
        List<Double> configuredLevelWeights,
        BigDecimal microprice,
        BigDecimal micropriceMinusMidPrice,
        Integer totalBuyQuantity,
        Integer totalSellQuantity,
        Double totalOrderQueueImbalance
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public DepthMetrics {
        configuredLevelWeights = configuredLevelWeights != null ? List.copyOf(configuredLevelWeights) : List.of();
    }

    public boolean hasValidFiveLevelImbalance() {
        return fiveLevelImbalance != null && !Double.isNaN(fiveLevelImbalance) && !Double.isInfinite(fiveLevelImbalance);
    }

    public boolean hasValidMicroprice() {
        return microprice != null && microprice.compareTo(BigDecimal.ZERO) > 0;
    }

    public static DepthMetrics empty(List<Double> configuredWeights) {
        return new DepthMetrics(
                null, null, null, null,
                null, null, null, null,
                0, 0,
                null, null,
                null, null, null,
                configuredWeights,
                null, null,
                null, null, null
        );
    }
}