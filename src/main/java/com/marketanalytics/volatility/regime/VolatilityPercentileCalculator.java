package com.marketanalytics.volatility.regime;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maintains rolling empirical distributions of Realized Volatility, ATM Implied Volatility,
 * and INDIA VIX to compute data-driven historical percentile ranks [0.0, 1.0].
 */
@Component
public class VolatilityPercentileCalculator {

    private final int maxRollingHistorySize;
    private final int minSamplesForPercentile;
    private final ConcurrentHashMap<String, Deque<Double>> historyByMetricKey = new ConcurrentHashMap<>();

    public VolatilityPercentileCalculator(
            @Value("${analytics.volatility.regime.percentile-history-size:500}") int maxRollingHistorySize,
            @Value("${analytics.volatility.regime.min-percentile-samples:20}") int minSamplesForPercentile
    ) {
        this.maxRollingHistorySize = Math.max(50, maxRollingHistorySize);
        this.minSamplesForPercentile = Math.max(5, minSamplesForPercentile);
    }

    public Optional<Double> recordAndComputePercentile(String metricKey, Double observation) {
        if (metricKey == null || observation == null
                || Double.isNaN(observation) || Double.isInfinite(observation) || observation <= 0.0) {
            return Optional.empty();
        }

        Deque<Double> deque = historyByMetricKey.computeIfAbsent(metricKey, k -> new ArrayDeque<>(maxRollingHistorySize));
        List<Double> snapshot;

        synchronized (deque) {
            deque.addLast(observation);
            while (deque.size() > maxRollingHistorySize) {
                deque.removeFirst();
            }
            if (deque.size() < minSamplesForPercentile) {
                return Optional.empty();
            }
            snapshot = new ArrayList<>(deque);
        }

        int countLessOrEqual = 0;
        for (double val : snapshot) {
            if (val <= observation) {
                countLessOrEqual++;
            }
        }

        double percentile = (double) countLessOrEqual / (double) snapshot.size();
        return Optional.of(Math.clamp(percentile, 0.0, 1.0));
    }

    public Optional<Double> computeShortTermChange(String metricKey, int lookbackSteps) {
        Deque<Double> deque = historyByMetricKey.get(metricKey);
        if (deque == null || lookbackSteps <= 0) {
            return Optional.empty();
        }
        synchronized (deque) {
            if (deque.size() <= lookbackSteps) {
                return Optional.empty();
            }
            List<Double> list = new ArrayList<>(deque);
            double current = list.getLast();
            double prior = list.get(list.size() - 1 - lookbackSteps);
            return Optional.of(current - prior);
        }
    }
}