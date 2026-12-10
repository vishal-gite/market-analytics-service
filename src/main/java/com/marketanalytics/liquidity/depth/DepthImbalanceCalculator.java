package com.marketanalytics.liquidity.depth;

import org.springframework.stereotype.Component;

/**
 * Computes Order Book Depth Imbalance (Section 12.3):
 * Imbalance = (BidQty - AskQty) / (BidQty + AskQty) in [-1.0, +1.0]
 * Strictly enforces Section 12.3 rule: if total quantity (BidQty + AskQty) is zero or null,
 * returns null — never converts a zero denominator into 0.0 imbalance.
 */
@Component
public class DepthImbalanceCalculator {

    public Double calculateFromQuantities(Long bidQuantity, Long askQuantity) {
        if (bidQuantity == null || askQuantity == null || bidQuantity < 0L || askQuantity < 0L) {
            return null;
        }
        double bid = bidQuantity.doubleValue();
        double ask = askQuantity.doubleValue();
        double total = bid + ask;
        if (!Double.isFinite(total) || total <= 0.0) {
            // Section 12.3: Zero denominator must return null, NEVER 0.0
            return null;
        }
        return (bid - ask) / total;
    }

    public Double calculateFromIntegers(Integer bidQuantity, Integer askQuantity) {
        if (bidQuantity == null || askQuantity == null) {
            return null;
        }
        return calculateFromQuantities(bidQuantity.longValue(), askQuantity.longValue());
    }

    public Double calculateFromWeightedDoubles(Double weightedBidDepth, Double weightedAskDepth) {
        if (weightedBidDepth == null || weightedAskDepth == null
                || !Double.isFinite(weightedBidDepth) || !Double.isFinite(weightedAskDepth)
                || weightedBidDepth < 0.0 || weightedAskDepth < 0.0) {
            return null;
        }
        double total = weightedBidDepth + weightedAskDepth;
        if (!Double.isFinite(total) || total <= 1e-9) {
            return null;
        }
        return (weightedBidDepth - weightedAskDepth) / total;
    }
}