package com.qfae.api.model;

import com.qfae.greeks.model.GreeksCalculationResult;
import com.qfae.pricing.model.PricingResult;
import com.qfae.quality.model.MetricQualityResult;
import com.qfae.synchronization.model.SynchronizationResult.SynchronizationStatus;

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
