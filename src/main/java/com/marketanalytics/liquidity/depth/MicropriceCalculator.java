package com.marketanalytics.liquidity.depth;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Computes best-level Order Book Microprice (Section 12.5):
 * Microprice = (AskPrice * BidQty + BidPrice * AskQty) / (BidQty + AskQty)
 * Requires valid two-sided uncrossed prices and strictly positive best-level quantities.
 */
@Component
public class MicropriceCalculator {

    public record MicropriceCalculation(
            BigDecimal microprice,
            BigDecimal micropriceMinusMidPrice
    ) {}

    public MicropriceCalculation calculate(
            BigDecimal bestBidPrice,
            Integer bestBidQuantity,
            BigDecimal bestAskPrice,
            Integer bestAskQuantity,
            BigDecimal midPrice
    ) {
        if (bestBidPrice == null || bestAskPrice == null
                || bestBidQuantity == null || bestAskQuantity == null) {
            return new MicropriceCalculation(null, null);
        }

        if (bestBidPrice.compareTo(BigDecimal.ZERO) <= 0
                || bestAskPrice.compareTo(BigDecimal.ZERO) <= 0
                || bestAskPrice.compareTo(bestBidPrice) < 0) {
            return new MicropriceCalculation(null, null);
        }

        if (bestBidQuantity <= 0 || bestAskQuantity <= 0) {
            return new MicropriceCalculation(null, null);
        }

        long totalQty = (long) bestBidQuantity + (long) bestAskQuantity;
        BigDecimal askWeightedByBid = bestAskPrice.multiply(BigDecimal.valueOf(bestBidQuantity));
        BigDecimal bidWeightedByAsk = bestBidPrice.multiply(BigDecimal.valueOf(bestAskQuantity));

        BigDecimal microprice = askWeightedByBid.add(bidWeightedByAsk)
                .divide(BigDecimal.valueOf(totalQty), 4, RoundingMode.HALF_UP);

        BigDecimal diffFromMid = midPrice != null
                ? microprice.subtract(midPrice).setScale(4, RoundingMode.HALF_UP)
                : null;

        return new MicropriceCalculation(microprice, diffFromMid);
    }
}