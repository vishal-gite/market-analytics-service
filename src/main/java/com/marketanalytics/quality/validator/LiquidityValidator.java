package com.marketanalytics.quality.validator;

import com.marketanalytics.liquidity.model.LiquidityQuality;
import com.marketanalytics.quality.model.AnalyticsQualityFlag;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import com.marketanalytics.quality.model.MetricQualityResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;

@Component
public class LiquidityValidator {

    public MetricQualityResult validateLiquidity(LiquidityQuality quality) {
        Set<AnalyticsQualityFlag> flags = EnumSet.noneOf(AnalyticsQualityFlag.class);
        if (quality == null) {
            return new MetricQualityResult("LIQUIDITY", AnalyticsQualityStatus.INVALID, null, flags, null, Instant.now(), "LiquidityQuality is null");
        }
        if (quality.bookCrossed()) {
            flags.add(AnalyticsQualityFlag.CROSS_MARKET_SPREAD);
            return new MetricQualityResult("LIQUIDITY", AnalyticsQualityStatus.INVALID, quality.status(), flags, null, Instant.now(), "Order book is crossed (Ask < Bid)");
        }
        if (quality.status() == LiquidityQuality.LiquidityQualityStatus.NOT_APPLICABLE_FOR_INDEX) {
            return new MetricQualityResult("LIQUIDITY", AnalyticsQualityStatus.VALID, quality.status(), flags, null, Instant.now(), "Index spot underlying (no order book)");
        }
        return new MetricQualityResult("LIQUIDITY", AnalyticsQualityStatus.VALID, quality.status(), flags, null, Instant.now(), "Liquidity validation passed");
    }
}