package com.marketanalytics.futures.spread;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class InterExpirySpreadCalculator {
    public BigDecimal calculateSpread(BigDecimal nextExpiryPrice, BigDecimal nearExpiryPrice) {
        if (nextExpiryPrice == null || nearExpiryPrice == null) {
            return null;
        }
        return nextExpiryPrice.subtract(nearExpiryPrice).setScale(4, RoundingMode.HALF_UP);
    }
}