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
        if (observations == null || observations.size() < 2 || annualizationPeriodsPerYear <= 0.0) {
            return new CloseToCloseEstimate(null, null, observations != null ? observations.size() : 0);
        }

        // Skip index 0 if we have at least 2 bars so all returns are true bar-to-bar returns
        int startIdx = observations.size() > 2 ? 1 : 0;
        int n = observations.size() - startIdx;
        if (n < 2) {
            return new CloseToCloseEstimate(null, null, n);
        }

        double sum = 0.0;
        double sumSquared = 0.0;
        for (int i = startIdx; i < observations.size(); i++) {
            double r = observations.get(i).intradayCloseToCloseReturn();
            sum += r;
            sumSquared += (r * r);
        }

        double mean = sum / (double) n;
        double sumCenteredSq = 0.0;
        for (int i = startIdx; i < observations.size(); i++) {
            double diff = observations.get(i).intradayCloseToCloseReturn() - mean;
            sumCenteredSq += (diff * diff);
        }

        double sampleVariance = sumCenteredSq / (double) (n - 1);
        double sampleAnnualized = Math.sqrt(Math.max(0.0, sampleVariance) * annualizationPeriodsPerYear);

        double zeroMeanVariance = sumSquared / (double) n;
        double zeroMeanAnnualized = Math.sqrt(Math.max(0.0, zeroMeanVariance) * annualizationPeriodsPerYear);

        return new CloseToCloseEstimate(sampleAnnualized, zeroMeanAnnualized, n);
    }
}