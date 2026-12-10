package com.marketanalytics.publishing.kafka;

import com.marketanalytics.publishing.model.AnalyticsEventType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class AnalyticsTopicResolver {

    private final String pricingTopic;
    private final String greeksTopic;
    private final String liquidityTopic;
    private final String underlyingVolatilityTopic;
    private final String surfaceTopic;
    private final String optionChainTopic;
    private final String futuresTopic;
    private final String qualityTopic;

    public AnalyticsTopicResolver(
            @Value("${analytics.publishing.topics.pricing:analytics.instrument.pricing}") String pricingTopic,
            @Value("${analytics.publishing.topics.greeks:analytics.instrument.greeks}") String greeksTopic,
            @Value("${analytics.publishing.topics.liquidity:analytics.instrument.liquidity}") String liquidityTopic,
            @Value("${analytics.publishing.topics.underlying-volatility:analytics.underlying.volatility}") String underlyingVolatilityTopic,
            @Value("${analytics.publishing.topics.surface:analytics.options.surface}") String surfaceTopic,
            @Value("${analytics.publishing.topics.option-chain:analytics.options.chain}") String optionChainTopic,
            @Value("${analytics.publishing.topics.futures:analytics.futures.analytics}") String futuresTopic,
            @Value("${analytics.publishing.topics.quality:analytics.quality.events}") String qualityTopic
    ) {
        this.pricingTopic = pricingTopic;
        this.greeksTopic = greeksTopic;
        this.liquidityTopic = liquidityTopic;
        this.underlyingVolatilityTopic = underlyingVolatilityTopic;
        this.surfaceTopic = surfaceTopic;
        this.optionChainTopic = optionChainTopic;
        this.futuresTopic = futuresTopic;
        this.qualityTopic = qualityTopic;
    }

    public String resolveTopic(AnalyticsEventType eventType) {
        if (eventType == null) {
            return pricingTopic;
        }
        return switch (eventType) {
            case INSTRUMENT_PRICING_UPDATED -> pricingTopic;
            case INSTRUMENT_GREEKS_UPDATED -> greeksTopic;
            case INSTRUMENT_LIQUIDITY_UPDATED -> liquidityTopic;
            case UNDERLYING_VOLATILITY_UPDATED -> underlyingVolatilityTopic;
            case OPTIONS_SURFACE_UPDATED -> surfaceTopic;
            case OPTIONS_CHAIN_UPDATED -> optionChainTopic;
            case FUTURES_ANALYTICS_UPDATED -> futuresTopic;
            case ANALYTICS_QUALITY_RECORDED -> qualityTopic;
        };
    }
}