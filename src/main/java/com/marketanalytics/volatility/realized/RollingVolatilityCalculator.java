package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.BarReturnObservation;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Approach A: Close-to-Close Realized Volatility Estimator.
 * Computes both unbiased sample standard deviation and zero-mean realized volatility, scaled by sqrt(N).
 */
@Component
public class RollingVolatilityCalculator {

    public record CloseToCloseEstimate(
            Double sampleAnnualizedVol,
            Double zeroMeanAnnualizedVol,
            int sampleSize
    ) {}

    public CloseToCloseEstimate calculate(
            List<BarReturnObservation> observations,
            double annualizationPeriodsPerYear
    ) {
        if (observations == null || !Double.isFinite(annualizationPeriodsPerYear) || annualizationPeriodsPerYear <= 0) {
            return new CloseToCloseEstimate(null, null, 0);
        }
        int n = 0;
        double mean = 0, centered = 0, squares = 0;
        for (var observation : observations) {
            double value = observation.intradayCloseToCloseReturn();
            if (!Double.isFinite(value)) continue;
            n++;
            double delta = value - mean;
            mean += delta / n;
            centered += delta * (value - mean);
            squares += value * value;
        }
        if (n < 2) return new CloseToCloseEstimate(null, null, n);
        double annualSample = centered / (n - 1) * annualizationPeriodsPerYear;
        double annualZeroMean = squares / n * annualizationPeriodsPerYear;
        return new CloseToCloseEstimate(Double.isFinite(annualSample) ? Math.sqrt(annualSample) : null,
                Double.isFinite(annualZeroMean) ? Math.sqrt(annualZeroMean) : null, n);
    }
}
