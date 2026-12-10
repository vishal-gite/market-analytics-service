package com.marketanalytics.quality.validator;

import com.marketanalytics.optionchain.model.ChainCompleteness;
import com.marketanalytics.quality.model.AnalyticsQualityFlag;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import com.marketanalytics.quality.model.MetricQualityResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;

@Component
public class OptionChainValidator {

    public MetricQualityResult validateCompleteness(ChainCompleteness completeness) {
        Set<AnalyticsQualityFlag> flags = EnumSet.noneOf(AnalyticsQualityFlag.class);
        if (completeness == null) {
            return new MetricQualityResult("OPTION_CHAIN", AnalyticsQualityStatus.INVALID, null, flags, null, Instant.now(), "ChainCompleteness is null");
        }
        if (!completeness.meetsMinimumCoverageThreshold()) {
            flags.add(AnalyticsQualityFlag.INSUFFICIENT_STRIKE_COVERAGE);
            return new MetricQualityResult("OPTION_CHAIN", AnalyticsQualityStatus.PARTIAL, completeness.freshPairCoverageRatio(), flags, null, Instant.now(), "Option chain pair coverage is below configured threshold");
        }
        return new MetricQualityResult("OPTION_CHAIN", AnalyticsQualityStatus.VALID, completeness.freshPairCoverageRatio(), flags, null, Instant.now(), "Option chain completeness validation passed");
    }
}