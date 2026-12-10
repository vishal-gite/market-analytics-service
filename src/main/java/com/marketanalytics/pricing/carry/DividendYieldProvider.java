package com.marketanalytics.pricing.carry;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
public class DividendYieldProvider {

    private final double defaultDividendYield;

    public DividendYieldProvider(
            @Value("${analytics.pricing.default-dividend-yield:0.012}") double defaultDividendYield
    ) {
        this.defaultDividendYield = defaultDividendYield;
    }

    public double getDividendYield(LocalDate valuationDate, String underlyingSymbol) {
        // Can be extended to compute futures-implied carry q = r - ln(F/S)/T
        return defaultDividendYield;
    }
}