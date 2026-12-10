package com.marketanalytics.instrument.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents a specific snapshot version of the upstream Instrument Master in Service 1.
 */
public record InstrumentMasterVersion(
        UUID versionId,
        long versionNumber,
        String checksumSha256,
        String status,
        int totalRecords,
        int equityCount,
        int derivativeCount,
        Instant activatedAt,
        Instant createdAt,
        Instant loadedIntoAnalyticsAt
) {
    public InstrumentMasterVersion {
        Objects.requireNonNull(versionId, "versionId cannot be null");
        Objects.requireNonNull(checksumSha256, "checksumSha256 cannot be null");
        Objects.requireNonNull(status, "status cannot be null");
        if (loadedIntoAnalyticsAt == null) {
            loadedIntoAnalyticsAt = Instant.now();
        }
    }

    public boolean isActiveStatus() {
        return "ACTIVE".equalsIgnoreCase(status) || "VERIFIED".equalsIgnoreCase(status);
    }
}