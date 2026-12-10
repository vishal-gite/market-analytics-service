package com.marketanalytics.synchronization.ordering;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks monotonic event-time watermarks per instrument token and per underlying ecosystem.
 * Detects out-of-order arrivals and excessive forward clock drift.
 */
@Component
public class EventTimeOrderingService {

    public enum OrderingClassification {
        IN_ORDER,
        SAME_TIMESTAMP_UPDATE,
        OUT_OF_ORDER_LATE,
        FUTURE_CLOCK_DRIFT
    }

    public record OrderingEvaluation(
            long instrumentToken,
            OrderingClassification classification,
            Instant eventTimestamp,
            Instant previousWatermark,
            Instant updatedWatermark,
            Duration latenessOrDrift
    ) {
        public boolean isMonotonicOrEqual() {
            return classification == OrderingClassification.IN_ORDER
                    || classification == OrderingClassification.SAME_TIMESTAMP_UPDATE;
        }
    }

    private final ConcurrentHashMap<Long, Instant> tokenWatermarks = new ConcurrentHashMap<>(8192);
    private final ConcurrentHashMap<String, Instant> underlyingWatermarks = new ConcurrentHashMap<>(16);
    private final Duration maxAllowedFutureDrift;

    public EventTimeOrderingService(
            @Value("${analytics.synchronization.max-future-clock-drift-ms:2000}") long maxFutureDriftMs
    ) {
        this.maxAllowedFutureDrift = Duration.ofMillis(Math.max(250L, maxFutureDriftMs));
    }

    public OrderingEvaluation evaluateAndAdvanceTokenWatermark(
            long instrumentToken,
            String underlyingSymbol,
            Instant eventTimestamp,
            Instant referenceSystemTime
    ) {
        Instant effectiveSystemNow = referenceSystemTime != null ? referenceSystemTime : Instant.now();

        // 1. Check forward clock drift against system ingress clock
        if (eventTimestamp.isAfter(effectiveSystemNow.plus(maxAllowedFutureDrift))) {
            Duration drift = Duration.between(effectiveSystemNow, eventTimestamp);
            Instant existing = tokenWatermarks.get(instrumentToken);
            return new OrderingEvaluation(
                    instrumentToken,
                    OrderingClassification.FUTURE_CLOCK_DRIFT,
                    eventTimestamp,
                    existing,
                    existing != null ? existing : effectiveSystemNow,
                    drift
            );
        }

        // 2. Compare and atomically advance token high-watermark
        final Instant[] prevHolder = new Instant[1];
        Instant updated = tokenWatermarks.compute(instrumentToken, (token, prev) -> {
            prevHolder[0] = prev;
            if (prev == null || eventTimestamp.isAfter(prev)) {
                return eventTimestamp;
            }
            return prev;
        });

        if (underlyingSymbol != null && !underlyingSymbol.isBlank()) {
            String cleanUnderlying = underlyingSymbol.trim().toUpperCase();
            underlyingWatermarks.compute(cleanUnderlying, (sym, prev) ->
                    (prev == null || eventTimestamp.isAfter(prev)) ? eventTimestamp : prev
            );
        }

        Instant prev = prevHolder[0];
        if (prev == null || eventTimestamp.isAfter(prev)) {
            return new OrderingEvaluation(
                    instrumentToken,
                    OrderingClassification.IN_ORDER,
                    eventTimestamp,
                    prev,
                    updated,
                    Duration.ZERO
            );
        }
        if (eventTimestamp.equals(prev)) {
            return new OrderingEvaluation(
                    instrumentToken,
                    OrderingClassification.SAME_TIMESTAMP_UPDATE,
                    eventTimestamp,
                    prev,
                    updated,
                    Duration.ZERO
            );
        }

        Duration lateness = Duration.between(eventTimestamp, prev);
        return new OrderingEvaluation(
                instrumentToken,
                OrderingClassification.OUT_OF_ORDER_LATE,
                eventTimestamp,
                prev,
                updated,
                lateness
        );
    }

    public Optional<Instant> getTokenWatermark(long instrumentToken) {
        return Optional.ofNullable(tokenWatermarks.get(instrumentToken));
    }

    public Optional<Instant> getUnderlyingWatermark(String underlyingSymbol) {
        if (underlyingSymbol == null || underlyingSymbol.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(underlyingWatermarks.get(underlyingSymbol.trim().toUpperCase()));
    }
}