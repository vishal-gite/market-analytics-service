package com.qfae.greeks.calculator;

import com.qfae.pricing.blackscholes.NormalDistribution;
import org.springframework.stereotype.Component;

/**
 * Computes analytical Black-Scholes-Merton Gamma for European options:
 * Gamma = (exp(-q * T) * pdf(d1)) / (S * sigma * sqrt(T))
 */
@Component
public class GammaCalculator {

    public double calculate(
            double spotPrice,
            double d1,
            double impliedVolatility,
            double dividendYield,
            double timeToExpiryYears
    ) {
        double sqrtT = Math.sqrt(timeToExpiryYears);
        double denominator = spotPrice * impliedVolatility * sqrtT;
        if (denominator <= 0.0 || Double.isNaN(denominator) || Double.isInfinite(denominator)) {
            return Double.NaN;
        }
        double eqt = Math.exp(-dividendYield * timeToExpiryYears);
        double pdfD1 = NormalDistribution.pdf(d1);
        return (eqt * pdfD1) / denominator;
    }
}