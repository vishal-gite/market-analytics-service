package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Approach D: Rogers-Satchell Drift-Independent OHLC Realized Volatility Estimator:
 * sigma_RS^2 = (1 / n) * sum( ln(H_i / C_i)*ln(H_i / O_i) + ln(L_i / C_i)*ln(L_i / O_i) )
 */
@Component
public class RogersSatchellVolatilityCalculator {

    public double calculatePeriodVariance(List<OhlcBarObservation> bars) {
        if (bars == null || bars.isEmpty()) {
            return Double.NaN;
        }

        int n = bars.size();
        double sum = 0.0;

        for (OhlcBarObservation bar : bars) {
            if (bar == null || !bar.isValidRealTradedBar()) return Double.NaN;
            double o = bar.open().doubleValue();
            double h = bar.high().doubleValue();
            double l = bar.low().doubleValue();
            double c = bar.close().doubleValue();

            double term = (LogReturnCalculator.logRatio(h, c) * LogReturnCalculator.logRatio(h, o)) + (LogReturnCalculator.logRatio(l, c) * LogReturnCalculator.logRatio(l, o));
            if (!Double.isFinite(term)) {
                return Double.NaN;
            }
            sum += term;
        }

        return sum / (double) n;
    }

    public Double calculate(List<OhlcBarObservation> bars, double annualizationPeriodsPerYear) {
        if (bars == null || bars.size() < 2 || !Double.isFinite(annualizationPeriodsPerYear) || annualizationPeriodsPerYear <= 0.0) {
            return null;
        }
        double periodVariance = calculatePeriodVariance(bars);
        if (Double.isNaN(periodVariance)) {
            return null;
        }
        if (!Double.isFinite(periodVariance) || periodVariance < 0.0) {
            return null;
        }
        double annual = periodVariance * annualizationPeriodsPerYear;
        return Double.isFinite(annual) ? Math.sqrt(annual) : null;
    }
}