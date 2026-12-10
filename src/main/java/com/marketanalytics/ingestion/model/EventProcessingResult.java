package com.marketanalytics.ingestion.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents the final processing outcome of an IncomingMarketEvent in Module 1.
 * Explicitly controls whether the Kafka consumer offset is safe to commit.
 */
public record EventProcessingResult(
        UUID eventId,
        long instrumentToken,
        String sourceTopic,
        int sourcePartition,
        long sourceOffset,
        ProcessingOutcomeStatus status,
        boolean shouldCommitOffset,
        Instant processedAt,
        String diagnosticMessage
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum ProcessingOutcomeStatus {
        PROCESSED_SUCCESS,
        DUPLICATE_EVENT_SKIPPED,
        FILTERED_SYNTHETIC_OR_UNCLOSED_CANDLE,
        FILTERED_OUT_OF_ORDER_LATE_EVENT,
        QUARANTINED_UNKNOWN_INSTRUMENT,
        QUARANTINED_INVALID_EVENT_TO_DLQ,
        RETRYABLE_PROCESSING_FAILURE
    }

    public EventProcessingResult {
        Objects.requireNonNull(status, "status cannot be null");
        Objects.requireNonNull(processedAt, "processedAt cannot be null");
    }

    public boolean isSuccessOrTerminalSkip() {
        return status != ProcessingOutcomeStatus.RETRYABLE_PROCESSING_FAILURE;
    }

    public static EventProcessingResult success(
            UUID eventId,
            long instrumentToken,
            String topic,
            int partition,
            long offset,
            String message
    ) {
        return new EventProcessingResult(
                eventId,
                instrumentToken,
                topic,
                partition,
                offset,
                ProcessingOutcomeStatus.PROCESSED_SUCCESS,
                true,
                Instant.now(),
                message
        );
    }

    public static EventProcessingResult duplicateSkipped(
            UUID eventId,
            long instrumentToken,
            String topic,
            int partition,
            long offset
    ) {
        return new EventProcessingResult(
                eventId,
                instrumentToken,
                topic,
                partition,
                offset,
                ProcessingOutcomeStatus.DUPLICATE_EVENT_SKIPPED,
                true,
                Instant.now(),
                "Duplicate eventId already processed: " + eventId
        );
    }

    public static EventProcessingResult filtered(
            UUID eventId,
            long instrumentToken,
            String topic,
            int partition,
            long offset,
            ProcessingOutcomeStatus filterStatus,
            String reason
    ) {
        return new EventProcessingResult(
                eventId,
                instrumentToken,
                topic,
                partition,
                offset,
                filterStatus,
                true,
                Instant.now(),
                reason
        );
    }

    public static EventProcessingResult quarantinedToDlq(
            UUID eventId,
            long instrumentToken,
            String topic,
            int partition,
            long offset,
            String reason
    ) {
        return new EventProcessingResult(
                eventId,
                instrumentToken,
                topic,
                partition,
                offset,
                ProcessingOutcomeStatus.QUARANTINED_INVALID_EVENT_TO_DLQ,
                true,
                Instant.now(),
                reason
        );
    }

    public static EventProcessingResult retryableFailure(
            UUID eventId,
            long instrumentToken,
            String topic,
            int partition,
            long offset,
            String reason
    ) {
        return new EventProcessingResult(
                eventId,
                instrumentToken,
                topic,
                partition,
                offset,
                ProcessingOutcomeStatus.RETRYABLE_PROCESSING_FAILURE,
                false, // NEVER commit offset when processing state is not safely persisted/recovered
                Instant.now(),
                reason
        );
    }
}