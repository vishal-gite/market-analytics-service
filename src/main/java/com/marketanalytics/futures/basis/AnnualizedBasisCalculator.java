package com.marketanalytics.futures.basis;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
public class AnnualizedBasisCalculator {
    public Double calculate(BigDecimal spotPrice, BigDecimal futuresPrice, double timeToExpiryYears) {
        if (spotPrice == null || futuresPrice == null
                || spotPrice.signum() <= 0 || futuresPrice.signum() <= 0
                || !Double.isFinite(timeToExpiryYears) || timeToExpiryYears <= 0.0) {
            return null;
        }
        double s = spotPrice.doubleValue();
        double f = futuresPrice.doubleValue();
        double annualizedBasis = ((f - s) / s) / timeToExpiryYears * 100.0;
        return Double.isFinite(annualizedBasis) ? annualizedBasis : null;
    }
}