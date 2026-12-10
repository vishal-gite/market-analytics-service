package com.marketanalytics.liquidity.model;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * Immutable representation of top-of-book Bid/Ask spread and mid-price metrics (Sections 12.1, 12.2 & 25).
 * Preserves null when a valid two-sided quote is unavailable rather than substituting zero.
 */
public record SpreadMetrics(
        BigDecimal bestBidPrice,
        BigDecimal bestAskPrice,
        BigDecimal midPrice,
        BigDecimal lastTradedPrice,
        BigDecimal absoluteSpread,
        Double relativeSpreadPercent,
        Double relativeSpreadBps,
        Double spreadInTicks,
        BigDecimal ltpToMidDeviation,
        BigDecimal spreadChangeFromPrior,
        Double rollingSpreadMean,
        Double rollingSpreadStdDev
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public boolean hasValidSpread() {
        return absoluteSpread != null
                && absoluteSpread.compareTo(BigDecimal.ZERO) >= 0
                && relativeSpreadPercent != null
                && !Double.isNaN(relativeSpreadPercent);
    }

    public static SpreadMetrics empty(BigDecimal lastTradedPrice) {
        return new SpreadMetrics(
                null, null, null, lastTradedPrice,
                null, null, null, null, null, null, null, null
        );
    }
}