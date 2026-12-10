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
            double o = bar.open().doubleValue();
            double h = bar.high().doubleValue();
            double l = bar.low().doubleValue();
            double c = bar.close().doubleValue();

            double term = (Math.log(h / c) * Math.log(h / o)) + (Math.log(l / c) * Math.log(l / o));
            if (!Double.isFinite(term)) {
                return Double.NaN;
            }
            sum += term;
        }

        return sum / (double) n;
    }

    public Double calculate(List<OhlcBarObservation> bars, double annualizationPeriodsPerYear) {
        if (bars == null || bars.size() < 2 || annualizationPeriodsPerYear <= 0.0) {
            return null;
        }
        double periodVariance = calculatePeriodVariance(bars);
        if (Double.isNaN(periodVariance)) {
            return null;
        }
        if (!Double.isFinite(periodVariance) || periodVariance <= 0.0) {
            return null;
        }
        return Math.sqrt(periodVariance * annualizationPeriodsPerYear);
    }
}