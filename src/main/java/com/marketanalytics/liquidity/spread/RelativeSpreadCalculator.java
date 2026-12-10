package com.marketanalytics.liquidity.spread;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * Computes Relative Bid-Ask Spread in percentage and basis points (Section 12.2):
 * RelativeSpread% = ((Ask - Bid) / ((Ask + Bid) / 2)) * 100
 */
@Component
public class RelativeSpreadCalculator {

    public record RelativeSpreadValues(
            Double relativeSpreadPercent,
            Double relativeSpreadBps
    ) {}

    public RelativeSpreadValues calculate(BigDecimal absoluteSpread, BigDecimal midPrice) {
        if (absoluteSpread == null || midPrice == null
                || absoluteSpread.compareTo(BigDecimal.ZERO) < 0
                || midPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return new RelativeSpreadValues(null, null);
        }

        double spreadDouble = absoluteSpread.doubleValue();
        double midDouble = midPrice.doubleValue();

        double pct = (spreadDouble / midDouble) * 100.0;
        double bps = pct * 100.0;

        return new RelativeSpreadValues(pct, bps);
    }
}