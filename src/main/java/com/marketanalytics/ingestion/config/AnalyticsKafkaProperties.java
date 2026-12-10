package com.marketanalytics.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for Module 1 Kafka ingestion topics, consumer group, and retry/DLQ policies.
 * Provides safe defaults matching Service 1's exact Kafka topic names so startup never fails if YAML keys are omitted.
 */
@ConfigurationProperties(prefix = "analytics.ingestion.kafka")
public record AnalyticsKafkaProperties(
        String consumerGroupId,
        String normalizedTicksTopic,
        String candles1mTopic,
        String candles5mTopic,
        String candles15mTopic,
        String candlesHtfTopic,
        String candlesCorrectedTopic,
        String systemEventsTopic,
        String qualityEventsTopic,
        String invalidEventsDlqTopic,
        int tickConsumerConcurrency,
        int candleConsumerConcurrency,
        int maxPollRecords,
        long retryBackoffIntervalMs,
        int maxRetryAttempts,
        long deduplicationTtlHours
) {
    public AnalyticsKafkaProperties {
        if (consumerGroupId == null || consumerGroupId.isBlank()) {
            consumerGroupId = "market-analytics-service-v1";
        }
        if (normalizedTicksTopic == null || normalizedTicksTopic.isBlank()) {
            normalizedTicksTopic = "marketdata.ticks.normalized";
        }
        if (candles1mTopic == null || candles1mTopic.isBlank()) {
            candles1mTopic = "marketdata.candles.1m";
        }
        if (candles5mTopic == null || candles5mTopic.isBlank()) {
            candles5mTopic = "marketdata.candles.5m";
        }
        if (candles15mTopic == null || candles15mTopic.isBlank()) {
            candles15mTopic = "marketdata.candles.15m";
        }
        if (candlesHtfTopic == null || candlesHtfTopic.isBlank()) {
            candlesHtfTopic = "marketdata.candles.htf";
        }
        if (candlesCorrectedTopic == null || candlesCorrectedTopic.isBlank()) {
            candlesCorrectedTopic = "marketdata.candles.corrected";
        }
        if (systemEventsTopic == null || systemEventsTopic.isBlank()) {
            systemEventsTopic = "marketdata.system.events";
        }
        if (qualityEventsTopic == null || qualityEventsTopic.isBlank()) {
            qualityEventsTopic = "marketdata.quality.dlq";
        }
        if (invalidEventsDlqTopic == null || invalidEventsDlqTopic.isBlank()) {
            invalidEventsDlqTopic = "marketanalytics.ingestion.invalid.dlq";
        }
        if (tickConsumerConcurrency <= 0) {
            tickConsumerConcurrency = 3;
        }
        if (candleConsumerConcurrency <= 0) {
            candleConsumerConcurrency = 2;
        }
        if (maxPollRecords <= 0) {
            maxPollRecords = 250;
        }
        if (retryBackoffIntervalMs <= 0L) {
            retryBackoffIntervalMs = 500L;
        }
        if (maxRetryAttempts <= 0) {
            maxRetryAttempts = 3;
        }
        if (deduplicationTtlHours <= 0L) {
            deduplicationTtlHours = 24L;
        }
    }

    public static AnalyticsKafkaProperties defaultProperties() {
        return new AnalyticsKafkaProperties(
                "market-analytics-service-v1",
                "marketdata.ticks.normalized",
                "marketdata.candles.1m",
                "marketdata.candles.5m",
                "marketdata.candles.15m",
                "marketdata.candles.htf",
                "marketdata.candles.corrected",
                "marketdata.system.events",
                "marketdata.quality.dlq",
                "marketanalytics.ingestion.invalid.dlq",
                3,
                2,
                250,
                500L,
                3,
                24L
        );
    }
}