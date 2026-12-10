package com.qfae.publishing.kafka;

import com.qfae.publishing.model.AnalyticsEventType;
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
            @Value("${qfae.publishing.topics.pricing:analytics.instrument.pricing}") String pricingTopic,
            @Value("${qfae.publishing.topics.greeks:analytics.instrument.greeks}") String greeksTopic,
            @Value("${qfae.publishing.topics.liquidity:analytics.instrument.liquidity}") String liquidityTopic,
            @Value("${qfae.publishing.topics.underlying-volatility:analytics.underlying.volatility}") String underlyingVolatilityTopic,
            @Value("${qfae.publishing.topics.surface:analytics.options.surface}") String surfaceTopic,
            @Value("${qfae.publishing.topics.option-chain:analytics.options.chain}") String optionChainTopic,
            @Value("${qfae.publishing.topics.futures:analytics.futures.analytics}") String futuresTopic,
            @Value("${qfae.publishing.topics.quality:analytics.quality.events}") String qualityTopic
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