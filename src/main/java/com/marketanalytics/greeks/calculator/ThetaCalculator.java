package com.marketanalytics.greeks.calculator;

import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import org.springframework.stereotype.Component;

/**
 * Computes analytical Black-Scholes-Merton Annual Theta and Daily Theta:
 * Daily Theta = Annual Theta / DayCountBasis
 */
@Component
public class ThetaCalculator {

    public record ThetaValues(
            double thetaAnnual,
            double thetaPerDay
    ) {}

    public ThetaValues calculate(
            OptionType optionType,
            double spotPrice,
            double strikePrice,
            double d1,
            double d2,
            double impliedVolatility,
            double riskFreeRate,
            double dividendYield,
            double timeToExpiryYears,
            int dayCountBasis
    ) {
        double sqrtT = Math.sqrt(timeToExpiryYears);
        double eqt = Math.exp(-dividendYield * timeToExpiryYears);
        double ert = Math.exp(-riskFreeRate * timeToExpiryYears);
        double pdfD1 = NormalDistribution.pdf(d1);

        double firstTerm = -(spotPrice * eqt * pdfD1 * impliedVolatility) / (2.0 * sqrtT);
        double annualTheta;

        if (optionType == OptionType.CE) {
            double nd1 = NormalDistribution.cdf(d1);
            double nd2 = NormalDistribution.cdf(d2);
            annualTheta = firstTerm
                    - (riskFreeRate * strikePrice * ert * nd2)
                    + (dividendYield * spotPrice * eqt * nd1);
        } else {
            double nMinusD1 = NormalDistribution.cdf(-d1);
            double nMinusD2 = NormalDistribution.cdf(-d2);
            annualTheta = firstTerm
                    + (riskFreeRate * strikePrice * ert * nMinusD2)
                    - (dividendYield * spotPrice * eqt * nMinusD1);
        }

        int effectiveBasis = dayCountBasis > 0 ? dayCountBasis : 365;
        double dailyTheta = annualTheta / (double) effectiveBasis;

        return new ThetaValues(annualTheta, dailyTheta);
    }
}