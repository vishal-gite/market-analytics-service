package com.marketanalytics.quality.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

public record DataCompletenessReport(
        String entityIdentifier,
        int totalExpectedItems,
        int successfullyEvaluatedItems,
        int missingOrInvalidItemsCount,
        double completenessRatio,
        boolean meetsThreshold,
        Instant reportGeneratedAt,
        List<String> auditDiagnosticLogs
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public DataCompletenessReport {
        Objects.requireNonNull(entityIdentifier, "entityIdentifier cannot be null");
        Objects.requireNonNull(reportGeneratedAt, "reportGeneratedAt cannot be null");
        auditDiagnosticLogs = auditDiagnosticLogs != null ? List.copyOf(auditDiagnosticLogs) : List.of();
    }
}