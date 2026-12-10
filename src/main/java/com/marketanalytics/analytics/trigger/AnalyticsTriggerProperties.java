package com.marketanalytics.analytics.trigger;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "analytics.trigger")
public record AnalyticsTriggerProperties(
        boolean enabled,
        boolean underlyingTickEnabled,
        boolean optionTickEnabled,
        boolean futuresTickEnabled,
        boolean startupRecoveryEnabled,
        int maxContractsPerUnderlying,
        int expiryCount,
        int strikeCountEachSide,
        int workerConcurrency,
        int queueCapacity,
        long minimumTriggerIntervalMs,
        int maxRetries,
        long retryDelayMs,
        long shutdownTimeoutMs
) {
    public AnalyticsTriggerProperties {
        if (maxContractsPerUnderlying <= 0) {
            throw new IllegalArgumentException("analytics.trigger.max-contracts-per-underlying must be positive");
        }
        if (expiryCount < 0) {
            throw new IllegalArgumentException("analytics.trigger.expiry-count cannot be negative");
        }
        if (strikeCountEachSide < 0) {
            throw new IllegalArgumentException("analytics.trigger.strike-count-each-side cannot be negative");
        }
        if (workerConcurrency <= 0) {
            throw new IllegalArgumentException("analytics.trigger.worker-concurrency must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("analytics.trigger.queue-capacity must be positive");
        }
        if (minimumTriggerIntervalMs < 0) {
            throw new IllegalArgumentException("analytics.trigger.minimum-trigger-interval-ms cannot be negative");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("analytics.trigger.max-retries cannot be negative");
        }
        if (retryDelayMs < 0 || shutdownTimeoutMs <= 0) {
            throw new IllegalArgumentException("analytics.trigger retry delay must be nonnegative and shutdown timeout positive");
        }
    }

    public static AnalyticsTriggerProperties defaults() {
        return new AnalyticsTriggerProperties(
                true,
                true,
                true,
                true,
                true,
                100,
                1,
                0,
                4,
                1000,
                100,
                2,
                250,
                10_000
        );
    }
}
