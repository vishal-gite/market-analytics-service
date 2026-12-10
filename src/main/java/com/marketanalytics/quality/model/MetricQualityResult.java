package com.marketanalytics.quality.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public record MetricQualityResult(
        String metricName,
        AnalyticsQualityStatus status,
        Object evaluatedValue,
        Set<AnalyticsQualityFlag> flags,
        Instant sourceTimestamp,
        Instant evaluatedAt,
        String diagnosticMessage
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public MetricQualityResult {
        Objects.requireNonNull(metricName, "metricName cannot be null");
        Objects.requireNonNull(status, "status cannot be null");
        Objects.requireNonNull(evaluatedAt, "evaluatedAt cannot be null");
        flags = flags != null ? Set.copyOf(flags) : Set.of();
    }

    public boolean isUsable() {
        return status == AnalyticsQualityStatus.VALID
                || status == AnalyticsQualityStatus.PARTIAL
                || status == AnalyticsQualityStatus.PROVISIONAL;
    }

    public List<String> flagNames() {
        return flags.stream().map(Enum::name).sorted().toList();
    }
}