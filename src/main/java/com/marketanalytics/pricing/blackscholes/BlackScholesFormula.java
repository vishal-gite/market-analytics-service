package com.marketanalytics.pricing.blackscholes;

import com.marketanalytics.pricing.model.PricingInput;

public class BlackScholesFormula {

    public record CalculationOutputs(
            double callPrice,
            double putPrice,
            double deltaCall,
            double deltaPut,
            double gamma,
            double thetaCall,
            double thetaPut,
            double vega,
            double rhoCall,
            double rhoPut,
            double d1,
            double d2
    ) {}

    public static CalculationOutputs compute(PricingInput input, double volatility) {
        double s = input.spotPrice().doubleValue();
        double k = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double q = input.dividendYield();
        double sigma = Math.max(0.0001, volatility);

        if (t <= 0.0) {
            double intrinsicCall = Math.max(0.0, s - k);
            double intrinsicPut = Math.max(0.0, k - s);
            return new CalculationOutputs(
                    intrinsicCall, intrinsicPut,
                    s >= k ? 1.0 : 0.0, s >= k ? 0.0 : -1.0,
                    0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
            );
        }

        double sqrtT = Math.sqrt(t);
        double d1 = (Math.log(s / k) + (r - q + 0.5 * sigma * sigma) * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;

        double ert = Math.exp(-r * t);
        double eqt = Math.exp(-q * t);

        double nd1 = NormalDistribution.cdf(d1);
        double nd2 = NormalDistribution.cdf(d2)  ;
        double nMinusD1 = NormalDistribution.cdf(-d1);
        double nMinusD2 = NormalDistribution.cdf(-d2);

        double callPrice = s * eqt * nd1 - k * ert * nd2;
        double putPrice = k * ert * nMinusD2 - s * eqt * nMinusD1;

        double deltaCall = eqt * nd1;
        double deltaPut = eqt * (nd1 - 1.0);

        double pdfD1 = NormalDistribution.pdf(d1);
        double gamma = (eqt * pdfD1) / (s * sigma * sqrtT);

        double vega = s * eqt * pdfD1 * sqrtT; // per 1.0 volatility unit

        double thetaCall = (- (s * eqt * pdfD1 * sigma) / (2.0 * sqrtT)
                - r * k * ert * nd2
                + q * s * eqt * nd1) / 365.0;

        double thetaPut = (- (s * eqt * pdfD1 * sigma) / (2.0 * sqrtT)
                + r * k * ert * nMinusD2
                - q * s * eqt * nMinusD1) / 365.0;

        double rhoCall = k * t * ert * nd2 / 100.0;
        double rhoPut = -k * t * ert * nMinusD2 / 100.0;

        return new CalculationOutputs(
                Math.max(0.0, callPrice),
                Math.max(0.0, putPrice),
                deltaCall, deltaPut, gamma,
                thetaCall, thetaPut,
                vega,
                rhoCall, rhoPut,
                d1, d2
        );
    }
}