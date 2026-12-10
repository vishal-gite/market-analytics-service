package com.qfae.quality.validator;

import com.qfae.quality.model.AnalyticsQualityFlag;
import com.qfae.quality.model.AnalyticsQualityStatus;
import com.qfae.quality.model.MetricQualityResult;
import com.qfae.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.EnumSet;
import java.util.Set;

@Component
public class VolatilityValidator {

    public MetricQualityResult validateSurface(VolatilitySurface surface) {
        Set<AnalyticsQualityFlag> flags = EnumSet.noneOf(AnalyticsQualityFlag.class);
        if (surface == null || surface.atmCompositeIv() == null) {
            flags.add(AnalyticsQualityFlag.INSUFFICIENT_STRIKE_COVERAGE);
            return new MetricQualityResult("VOLATILITY_SURFACE", AnalyticsQualityStatus.INSUFFICIENT_DATA, null, flags, null, Instant.now(), "Volatility surface or ATM IV is missing");
        }
        if (surface.surfaceCoverageRatio() < 0.50) {
            flags.add(AnalyticsQualityFlag.INSUFFICIENT_STRIKE_COVERAGE);
            return new MetricQualityResult("VOLATILITY_SURFACE", AnalyticsQualityStatus.PARTIAL, surface.surfaceCoverageRatio(), flags, null, Instant.now(), "Volatility surface coverage is below 50%");
        }
        return new MetricQualityResult("VOLATILITY_SURFACE", AnalyticsQualityStatus.VALID, surface.surfaceCoverageRatio(), flags, null, Instant.now(), "Volatility surface validation passed");
    }
}