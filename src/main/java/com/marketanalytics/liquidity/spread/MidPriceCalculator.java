package com.marketanalytics.liquidity.spread;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Computes two-sided fair reference Mid-Price:
 * MidPrice = (BestBid + BestAsk) / 2
 * Never substitutes zero for missing Bid or Ask, and returns null if the order book is crossed (Ask < Bid).
 */
@Component
public class MidPriceCalculator {

    private static final BigDecimal TWO = new BigDecimal("2");

    public BigDecimal calculateMidPrice(BigDecimal bestBidPrice, BigDecimal bestAskPrice) {
        if (bestBidPrice == null || bestAskPrice == null) {
            return null;
        }
        if (bestBidPrice.compareTo(BigDecimal.ZERO) <= 0 || bestAskPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }
        // Crossed market (Ask < Bid) does not have a valid mid-price
        if (bestAskPrice.compareTo(bestBidPrice) < 0) {
            return null;
        }
        return bestBidPrice.add(bestAskPrice).divide(TWO, 4, RoundingMode.HALF_UP);
    }

    public BigDecimal calculateLtpToMidDeviation(BigDecimal lastTradedPrice, BigDecimal midPrice) {
        if (lastTradedPrice == null || midPrice == null || lastTradedPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }
        return lastTradedPrice.subtract(midPrice).setScale(4, RoundingMode.HALF_UP);
    }
}