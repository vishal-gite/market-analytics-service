package com.marketanalytics.api.model;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;

import java.time.Instant;

public record OptionAnalyticsProcessingResult(
        long instrumentToken,
        boolean available,
        SynchronizationStatus synchronizationStatus,
        Instant marketAsOfTimestamp,
        PricingResult pricing,
        MetricQualityResult pricingQuality,
        boolean pricingPublished,
        GreeksCalculationResult greeks,
        MetricQualityResult greeksQuality,
        boolean greeksPublished,
        String diagnosticMessage
) {}
