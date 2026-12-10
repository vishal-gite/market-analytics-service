package com.marketanalytics.greeks.calculator;

import com.marketanalytics.greeks.model.GreeksConvention.RhoUnitConvention;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import org.springframework.stereotype.Component;

/**
 * Computes analytical Black-Scholes-Merton Rho:
 * Call Rho =  K * T * exp(-r * T) * N(d2)
 * Put Rho  = -K * T * exp(-r * T) * N(-d2)
 */
@Component
public class RhoCalculator {

    public record RhoValues(
            double rhoRaw,
            double rhoPerRatePoint
    ) {}

    public RhoValues calculate(
            OptionType optionType,
            double strikePrice,
            double d2,
            double riskFreeRate,
            double timeToExpiryYears,
            RhoUnitConvention unitConvention
    ) {
        double ert = Math.exp(-riskFreeRate * timeToExpiryYears);
        double rawRho;
        if (optionType == OptionType.CE) {
            rawRho = strikePrice * timeToExpiryYears * ert * NormalDistribution.cdf(d2);
        } else {
            rawRho = -strikePrice * timeToExpiryYears * ert * NormalDistribution.cdf(-d2);
        }

        double scale = unitConvention != null ? unitConvention.scaleFactor() : 0.01;
        double scaledRho = rawRho * scale;

        return new RhoValues(rawRho, scaledRho);
    }
}