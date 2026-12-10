package com.marketanalytics.ingestion.config;

import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamEventType;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.List;
import java.util.Set;

/**
 * Centralizes topic subscription mappings and ensures upstream 1m/5m/15m/htf candle topics
 * and DLQ topics exist in the Kafka cluster (resolving Section 1.3 blocker #2).
 */
@Configuration
@EnableConfigurationProperties(AnalyticsKafkaProperties.class)
public class KafkaTopicSubscriptionConfig {

    private final AnalyticsKafkaProperties properties;

    public KafkaTopicSubscriptionConfig(AnalyticsKafkaProperties properties) {
        this.properties = properties != null ? properties : AnalyticsKafkaProperties.defaultProperties();
    }

    public String getNormalizedTicksTopic() {
        return properties.normalizedTicksTopic();
    }

    public String getOneMinuteCandleTopic() {
        return properties.candles1mTopic();
    }

    public String getFiveMinuteCandleTopic() {
        return properties.candles5mTopic();
    }

    public String getFifteenMinuteCandleTopic() {
        return properties.candles15mTopic();
    }

    public String getHigherTimeframeCandleTopic() {
        return properties.candlesHtfTopic();
    }

    public String getCandleCorrectedTopic() {
        return properties.candlesCorrectedTopic();
    }

    public String getSystemEventsTopic() {
        return properties.systemEventsTopic();
    }

    public String getQualityEventsTopic() {
        return properties.qualityEventsTopic();
    }

    public String getInvalidEventsDlqTopic() {
        return properties.invalidEventsDlqTopic();
    }

    public List<String> getAllSubscribedUpstreamTopics() {
        return List.of(
                properties.normalizedTicksTopic(),
                properties.candles1mTopic(),
                properties.candles5mTopic(),
                properties.candles15mTopic(),
                properties.candlesHtfTopic(),
                properties.candlesCorrectedTopic(),
                properties.systemEventsTopic(),
                properties.qualityEventsTopic()
        );
    }

    public Set<UpstreamEventType> getAllowedEventTypesForTopic(String topic) {
        if (topic == null) {
            return Set.of();
        }
        if (topic.equals(properties.normalizedTicksTopic())) {
            return Set.of(UpstreamEventType.TICK_NORMALIZED);
        }
        if (topic.equals(properties.candles1mTopic())) {
            return Set.of(UpstreamEventType.CANDLE_ONE_MINUTE);
        }
        if (topic.equals(properties.candles5mTopic())) {
            return Set.of(UpstreamEventType.CANDLE_FIVE_MINUTE, UpstreamEventType.CANDLE_HIGHER_TIMEFRAME, UpstreamEventType.CANDLE_ONE_MINUTE);
        }
        if (topic.equals(properties.candles15mTopic())) {
            return Set.of(UpstreamEventType.CANDLE_FIFTEEN_MINUTE, UpstreamEventType.CANDLE_HIGHER_TIMEFRAME, UpstreamEventType.CANDLE_ONE_MINUTE);
        }
        if (topic.equals(properties.candlesHtfTopic())) {
            return Set.of(
                    UpstreamEventType.CANDLE_HIGHER_TIMEFRAME,
                    UpstreamEventType.CANDLE_FIVE_MINUTE,
                    UpstreamEventType.CANDLE_FIFTEEN_MINUTE
            );
        }
        if (topic.equals(properties.candlesCorrectedTopic())) {
            return Set.of(UpstreamEventType.CANDLE_CORRECTED);
        }
        if (topic.equals(properties.systemEventsTopic())) {
            return Set.of(UpstreamEventType.SYSTEM_MARKET_STATE);
        }
        if (topic.equals(properties.qualityEventsTopic())) {
            return Set.of(UpstreamEventType.QUALITY_QUARANTINE);
        }
        return Set.of();
    }

    @Bean
    public NewTopic ensureFiveMinuteCandlesTopic() {
        return TopicBuilder.name(properties.candles5mTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic ensureFifteenMinuteCandlesTopic() {
        return TopicBuilder.name(properties.candles15mTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic ensureHigherTimeframeCandlesTopic() {
        return TopicBuilder.name(properties.candlesHtfTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic ensureCandleCorrectedTopic() {
        return TopicBuilder.name(properties.candlesCorrectedTopic())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic ensureInvalidEventsDlqTopic() {
        return TopicBuilder.name(properties.invalidEventsDlqTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }
}