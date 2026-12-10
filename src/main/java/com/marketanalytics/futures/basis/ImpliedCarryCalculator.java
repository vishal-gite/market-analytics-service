package com.marketanalytics.futures.basis;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class ImpliedCarryCalculator {
    public Double calculate(BigDecimal spotPrice, BigDecimal futuresPrice, double timeToExpiryYears) {
        if (spotPrice == null || futuresPrice == null
                || spotPrice.compareTo(BigDecimal.ZERO) <= 0
                || futuresPrice.compareTo(BigDecimal.ZERO) <= 0
                || !Double.isFinite(timeToExpiryYears)
                || timeToExpiryYears <= 0.0) {
            return null;
        }
        double s = spotPrice.doubleValue();
        double f = futuresPrice.doubleValue();
        return Math.log(f / s) / timeToExpiryYears;
    }
}