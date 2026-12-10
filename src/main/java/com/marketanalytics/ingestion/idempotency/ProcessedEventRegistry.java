package com.marketanalytics.ingestion.idempotency;

import java.time.Duration;
import java.util.UUID;

/**
 * Contract for tracking processed Kafka event IDs to guarantee idempotent at-least-once ingestion.
 */
public interface ProcessedEventRegistry {

    boolean isAlreadyProcessed(UUID eventId);

    void markProcessed(UUID eventId, Duration ttl);

    void evict(UUID eventId);
}