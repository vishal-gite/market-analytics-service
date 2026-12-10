package com.marketanalytics.greeks.calculator;

import com.marketanalytics.greeks.model.GreeksConvention.VegaUnitConvention;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import org.springframework.stereotype.Component;

/**
 * Computes analytical Black-Scholes-Merton Vega:
 * Raw Vega = S * exp(-q * T) * pdf(d1) * sqrt(T) (per 1.00 = 100% vol change)
 * Vega_1pp = Raw Vega / 100.0 (per 1 percentage-point IV change)
 */
@Component
public class VegaCalculator {

    public record VegaValues(
            double vegaRaw,
            double vegaPerIvPoint
    ) {}

    public VegaValues calculate(
            double spotPrice,
            double d1,
            double dividendYield,
            double timeToExpiryYears,
            VegaUnitConvention unitConvention
    ) {
        double sqrtT = Math.sqrt(timeToExpiryYears);
        double eqt = Math.exp(-dividendYield * timeToExpiryYears);
        double pdfD1 = NormalDistribution.pdf(d1);

        double rawVega = spotPrice * eqt * pdfD1 * sqrtT;
        double scale = unitConvention != null ? unitConvention.scaleFactor() : 0.01;
        double scaledVega = rawVega * scale;

        return new VegaValues(rawVega, scaledVega);
    }
}