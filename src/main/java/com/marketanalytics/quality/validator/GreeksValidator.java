package com.marketanalytics.quality.validator;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.greeks.model.GreeksCalculationResult.GreeksCalculationStatus;
import com.marketanalytics.quality.model.AnalyticsQualityFlag;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import com.marketanalytics.quality.model.MetricQualityResult;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;

@Component
public class GreeksValidator {

    public MetricQualityResult validateGreeks(GreeksCalculationResult greeksResult) {
        Set<AnalyticsQualityFlag> flags = EnumSet.noneOf(AnalyticsQualityFlag.class);
        if (greeksResult == null || !greeksResult.isValid()) {
            return new MetricQualityResult("GREEKS", AnalyticsQualityStatus.INVALID, null, flags, null, Instant.now(), "Greeks calculation result is null or invalid");
        }

        if (greeksResult.status() == GreeksCalculationStatus.NEAR_EXPIRY_PROVISIONAL) {
            flags.add(AnalyticsQualityFlag.NEAR_EXPIRY_HIGH_GAMMA);
            return new MetricQualityResult("GREEKS", AnalyticsQualityStatus.PROVISIONAL, greeksResult.greeks(), flags, null, Instant.now(), "Provisional Greeks near expiry pin risk window");
        }

        return new MetricQualityResult("GREEKS", AnalyticsQualityStatus.VALID, greeksResult.greeks(), flags, null, Instant.now(), "Greeks validation passed");
    }
}