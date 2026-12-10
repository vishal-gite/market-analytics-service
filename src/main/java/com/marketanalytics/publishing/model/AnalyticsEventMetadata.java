package com.marketanalytics.publishing.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Common event envelope metadata required for all downstream Service 3 events (Section 21).
 */
public record AnalyticsEventMetadata(
        UUID eventId,
        AnalyticsEventType eventType,
        int schemaVersion,
        UUID analyticsRunId,
        Long instrumentToken,
        String underlyingSymbol,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<UUID> sourceEventIds,
        String instrumentMasterVersion,
        String modelVersion,
        String configurationVersion,
        String publisherInstanceId
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public AnalyticsEventMetadata {
        Objects.requireNonNull(eventId, "eventId cannot be null");
        Objects.requireNonNull(eventType, "eventType cannot be null");
        Objects.requireNonNull(analyticsRunId, "analyticsRunId cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        sourceEventIds = sourceEventIds != null ? List.copyOf(sourceEventIds) : List.of();
    }
}