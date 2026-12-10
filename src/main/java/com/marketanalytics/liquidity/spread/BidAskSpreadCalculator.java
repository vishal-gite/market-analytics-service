package com.marketanalytics.liquidity.spread;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Computes Absolute Bid-Ask Spread (Section 12.1):
 * Spread = Ask - Bid
 * Also computes the spread normalized by the contract's exchange tick size.
 */
@Component
public class BidAskSpreadCalculator {

    public record RawSpreadEvaluation(
            BigDecimal absoluteSpread,
            Double spreadInTicks,
            boolean crossed,
            boolean locked
    ) {}

    public RawSpreadEvaluation evaluateSpread(
            BigDecimal bestBidPrice,
            BigDecimal bestAskPrice,
            BigDecimal contractTickSize
    ) {
        if (bestBidPrice == null || bestAskPrice == null
                || bestBidPrice.compareTo(BigDecimal.ZERO) <= 0
                || bestAskPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return new RawSpreadEvaluation(null, null, false, false);
        }

        BigDecimal rawDiff = bestAskPrice.subtract(bestBidPrice).setScale(4, RoundingMode.HALF_UP);
        int cmp = rawDiff.compareTo(BigDecimal.ZERO);

        if (cmp < 0) {
            // Crossed book (Ask < Bid): return null for valid spread and flag crossed = true
            return new RawSpreadEvaluation(null, null, true, false);
        }

        boolean locked = (cmp == 0);
        Double ticks = null;
        if (contractTickSize != null && contractTickSize.compareTo(BigDecimal.ZERO) > 0) {
            ticks = rawDiff.divide(contractTickSize, 4, RoundingMode.HALF_UP).doubleValue();
        }

        return new RawSpreadEvaluation(rawDiff, ticks, false, locked);
    }
}