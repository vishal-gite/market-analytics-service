package com.marketanalytics.publishing.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.quality.model.MetricQualityResult;

import java.io.Serializable;
import java.util.Objects;

public record AnalyticsPublicationPayload<T>(
        T analytics,
        MetricQualityResult quality,
        InstrumentIdentity instrumentIdentity
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public AnalyticsPublicationPayload(T analytics, MetricQualityResult quality) {
        this(analytics, quality, null);
    }

    public AnalyticsPublicationPayload {
        Objects.requireNonNull(analytics, "analytics cannot be null");
        Objects.requireNonNull(quality, "quality cannot be null");
    }
}
