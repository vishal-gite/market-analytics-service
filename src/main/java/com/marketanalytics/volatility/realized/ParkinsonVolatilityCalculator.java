package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Approach B: Parkinson High-Low Range Realized Volatility Estimator:
 * sigma_P^2 = (1 / (4 * n * ln(2))) * sum( [ln(H_i / L_i)]^2 )
 */
@Component
public class ParkinsonVolatilityCalculator {

    private static final double FOUR_LN_2 = 4.0 * Math.log(2.0);

    public Double calculate(List<OhlcBarObservation> bars, double annualizationPeriodsPerYear) {
        if (bars == null || bars.size() < 2 || !Double.isFinite(annualizationPeriodsPerYear) || annualizationPeriodsPerYear <= 0.0) {
            return null;
        }

        int n = bars.size();
        double sumLogRangeSq = 0.0;

        for (OhlcBarObservation bar : bars) {
            if (bar == null || !bar.isValidRealTradedBar()) return null;
            double high = bar.high().doubleValue();
            double low = bar.low().doubleValue();
            if (high <= 0.0 || low <= 0.0 || high < low) {
                return null;
            }
            double logHl = LogReturnCalculator.logRatio(high, low);
            sumLogRangeSq += (logHl * logHl);
        }

        double variancePerPeriod = sumLogRangeSq / ((double) n * FOUR_LN_2);
        double annual = variancePerPeriod * annualizationPeriodsPerYear;
        return Double.isFinite(annual) ? Math.sqrt(annual) : null;
    }
}