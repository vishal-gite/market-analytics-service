package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Approach C: Garman-Klass OHLC Realized Volatility Estimator:
 * sigma_GK^2 = (1 / n) * sum( 0.5 * [ln(H_i / L_i)]^2 - (2*ln(2) - 1) * [ln(C_i / O_i)]^2 )
 */
@Component
public class GarmanKlassVolatilityCalculator {

    private static final double TWO_LN_2_MINUS_1 = (2.0 * Math.log(2.0)) - 1.0;

    public Double calculate(List<OhlcBarObservation> bars, double annualizationPeriodsPerYear) {
        if (bars == null || bars.size() < 2 || !Double.isFinite(annualizationPeriodsPerYear) || annualizationPeriodsPerYear <= 0.0) {
            return null;
        }

        int n = bars.size();
        double sumTerms = 0.0;

        for (OhlcBarObservation bar : bars) {
            if (bar == null || !bar.isValidRealTradedBar()) return null;
            double open = bar.open().doubleValue();
            double high = bar.high().doubleValue();
            double low = bar.low().doubleValue();
            double close = bar.close().doubleValue();

            double logHl = LogReturnCalculator.logRatio(high, low);
            double logCo = LogReturnCalculator.logRatio(close, open);

            double barTerm = (0.5 * logHl * logHl) - (TWO_LN_2_MINUS_1 * logCo * logCo);
            if (!Double.isFinite(barTerm)) {
                return null;
            }
            sumTerms += barTerm;
        }

        double variancePerPeriod = sumTerms / (double) n;
        if (!Double.isFinite(variancePerPeriod) || variancePerPeriod < 0.0) {
            return null;
        }
        double annual = variancePerPeriod * annualizationPeriodsPerYear;
        return Double.isFinite(annual) ? Math.sqrt(annual) : null;
    }
}