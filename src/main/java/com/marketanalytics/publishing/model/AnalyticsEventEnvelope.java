package com.marketanalytics.publishing.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Versioned Kafka event wrapper enclosing AnalyticsEventMetadata and domain payload.
 */
public record AnalyticsEventEnvelope<T>(
        AnalyticsEventMetadata metadata,
        T payload
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public AnalyticsEventEnvelope {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(payload, "payload cannot be null");
    }
}