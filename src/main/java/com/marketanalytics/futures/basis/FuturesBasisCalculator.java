package com.marketanalytics.futures.basis;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class FuturesBasisCalculator {
    public BigDecimal calculateAbsoluteBasis(BigDecimal spotPrice, BigDecimal futuresPrice) {
        if (spotPrice == null || futuresPrice == null || spotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }
        return futuresPrice.subtract(spotPrice).setScale(4, RoundingMode.HALF_UP);
    }
}