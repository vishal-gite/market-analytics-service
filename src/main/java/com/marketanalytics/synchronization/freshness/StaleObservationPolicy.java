package com.marketanalytics.synchronization.freshness;

import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.CalculationTargetType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Defines calculation-specific freshness and clock/event-skew tolerances.
 * Prevents applying a blind universal 1-second rule across heterogeneous analytics domains.
 */
@Component
public class StaleObservationPolicy {

    private final Duration maxSpotOptionSkew;
    private final Duration maxSpotFuturesSkew;
    private final Duration maxOptionFuturesSkew;
    private final Duration maxOptionChainSkew;
    private final Duration maxVolatilitySurfaceSkew;

    private final Duration maxUnderlyingSpotAge;
    private final Duration maxOptionQuoteAge;
    private final Duration maxOptionDepthAge;
    private final Duration maxFuturesQuoteAge;
    private final Duration maxChainMemberAge;
    private final double minValidOptionChainPairCoverage;
    private final boolean rejectStalePricingInputs;

    public StaleObservationPolicy(
            @Value("${analytics.synchronization.max-spot-option-skew-ms:1000}") long maxSpotOptionSkewMs,
            @Value("${analytics.synchronization.max-spot-futures-skew-ms:1000}") long maxSpotFuturesSkewMs,
            @Value("${analytics.synchronization.max-option-futures-skew-ms:1000}") long maxOptionFuturesSkewMs,
            @Value("${analytics.synchronization.max-option-chain-skew-ms:5000}") long maxOptionChainSkewMs,
            @Value("${analytics.synchronization.max-surface-skew-ms:3000}") long maxVolatilitySurfaceSkewMs,
            @Value("${analytics.synchronization.max-underlying-spot-age-ms:5000}") long maxUnderlyingSpotAgeMs,
            @Value("${analytics.synchronization.max-option-quote-age-ms:5000}") long maxOptionQuoteAgeMs,
            @Value("${analytics.synchronization.max-option-depth-age-ms:3000}") long maxOptionDepthAgeMs,
            @Value("${analytics.synchronization.max-futures-quote-age-ms:5000}") long maxFuturesQuoteAgeMs,
            @Value("${analytics.synchronization.max-chain-member-age-ms:15000}") long maxChainMemberAgeMs,
            @Value("${analytics.option-chain.min-valid-pair-coverage:0.90}") double minValidOptionChainPairCoverage,
            @Value("${analytics.quality.reject-stale-pricing-inputs:true}") boolean rejectStalePricingInputs
    ) {
        this.maxSpotOptionSkew = Duration.ofMillis(Math.max(100L, maxSpotOptionSkewMs));
        this.maxSpotFuturesSkew = Duration.ofMillis(Math.max(100L, maxSpotFuturesSkewMs));
        this.maxOptionFuturesSkew = Duration.ofMillis(Math.max(100L, maxOptionFuturesSkewMs));
        this.maxOptionChainSkew = Duration.ofMillis(Math.max(500L, maxOptionChainSkewMs));
        this.maxVolatilitySurfaceSkew = Duration.ofMillis(Math.max(500L, maxVolatilitySurfaceSkewMs));
        this.maxUnderlyingSpotAge = Duration.ofMillis(Math.max(500L, maxUnderlyingSpotAgeMs));
        this.maxOptionQuoteAge = Duration.ofMillis(Math.max(500L, maxOptionQuoteAgeMs));
        this.maxOptionDepthAge = Duration.ofMillis(Math.max(250L, maxOptionDepthAgeMs));
        this.maxFuturesQuoteAge = Duration.ofMillis(Math.max(500L, maxFuturesQuoteAgeMs));
        this.maxChainMemberAge = Duration.ofMillis(Math.max(1000L, maxChainMemberAgeMs));
        this.minValidOptionChainPairCoverage = Math.clamp(minValidOptionChainPairCoverage, 0.0, 1.0);
        this.rejectStalePricingInputs = rejectStalePricingInputs;
    }

    public Duration getMaxAllowedSkewFor(CalculationTargetType targetType) {
        if (targetType == null) {
            return maxSpotOptionSkew;
        }
        return switch (targetType) {
            case IMPLIED_VOLATILITY_AND_GREEKS -> maxSpotOptionSkew;
            case FUTURES_BASIS_AND_CARRY -> maxSpotFuturesSkew;
            case OPTION_CHAIN_PCR_AND_MAX_PAIN -> maxOptionChainSkew;
            case VOLATILITY_SURFACE_AND_SKEW -> maxVolatilitySurfaceSkew;
            case REALIZED_VOLATILITY -> maxUnderlyingSpotAge;
        };
    }

    public Duration getMaxSpotOptionSkew() {
        return maxSpotOptionSkew;
    }

    public Duration getMaxSpotFuturesSkew() {
        return maxSpotFuturesSkew;
    }

    public Duration getMaxOptionFuturesSkew() {
        return maxOptionFuturesSkew;
    }

    public Duration getMaxOptionChainSkew() {
        return maxOptionChainSkew;
    }

    public Duration getMaxVolatilitySurfaceSkew() {
        return maxVolatilitySurfaceSkew;
    }

    public Duration getMaxUnderlyingSpotAge() {
        return maxUnderlyingSpotAge;
    }

    public Duration getMaxOptionQuoteAge() {
        return maxOptionQuoteAge;
    }

    public Duration getMaxOptionDepthAge() {
        return maxOptionDepthAge;
    }

    public Duration getMaxFuturesQuoteAge() {
        return maxFuturesQuoteAge;
    }

    public Duration getMaxChainMemberAge() {
        return maxChainMemberAge;
    }

    public double getMinValidOptionChainPairCoverage() {
        return minValidOptionChainPairCoverage;
    }

    public boolean isRejectStalePricingInputs() {
        return rejectStalePricingInputs;
    }
}