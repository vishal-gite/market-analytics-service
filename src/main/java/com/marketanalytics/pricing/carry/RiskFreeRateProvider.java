package com.marketanalytics.pricing.carry;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
public class RiskFreeRateProvider {

    private final double defaultRiskFreeRate;

    public RiskFreeRateProvider(
            @Value("${analytics.pricing.default-risk-free-rate:0.065}") double defaultRiskFreeRate
    ) {
        this.defaultRiskFreeRate = defaultRiskFreeRate;
    }

    public double getRiskFreeRate(LocalDate valuationDate, String underlyingSymbol) {
        // Versioned yield curve or reference rate provider lookup can be plugged in here
        return defaultRiskFreeRate;
    }
}