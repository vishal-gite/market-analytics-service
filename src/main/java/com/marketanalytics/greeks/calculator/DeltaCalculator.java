package com.marketanalytics.greeks.calculator;

import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import org.springframework.stereotype.Component;

/**
 * Computes analytical Black-Scholes-Merton Delta for European Call and Put options:
 * Call Delta = exp(-q * T) * N(d1)
 * Put Delta  = exp(-q * T) * (N(d1) - 1)
 */
@Component
public class DeltaCalculator {

    public double calculate(OptionType optionType, double d1, double dividendYield, double timeToExpiryYears) {
        double eqt = Math.exp(-dividendYield * timeToExpiryYears);
        double nd1 = NormalDistribution.cdf(d1);
        if (optionType == OptionType.CE) {
            return eqt * nd1;
        }
        return eqt * (nd1 - 1.0);
    }
}