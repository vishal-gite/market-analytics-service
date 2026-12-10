package com.marketanalytics.instrument.service;

import java.time.Instant;

final class InstrumentBootstrapRetryPolicy {

    private final long initialDelayMs;
    private final long maximumDelayMs;
    private long nextDelayMs;
    private Instant nextAttemptAt = Instant.MIN;

    InstrumentBootstrapRetryPolicy(long initialDelayMs, long maximumDelayMs) {
        if (initialDelayMs <= 0 || maximumDelayMs < initialDelayMs) {
            throw new IllegalArgumentException("Bootstrap retry delays must be positive and maximum >= initial");
        }
        this.initialDelayMs = initialDelayMs;
        this.maximumDelayMs = maximumDelayMs;
        this.nextDelayMs = initialDelayMs;
    }

    synchronized boolean isDue(Instant now) {
        return !now.isBefore(nextAttemptAt);
    }

    synchronized long scheduleNext(Instant now) {
        long delay = nextDelayMs;
        nextAttemptAt = now.plusMillis(delay);
        nextDelayMs = delay >= maximumDelayMs / 2
                ? maximumDelayMs
                : Math.min(maximumDelayMs, delay * 2);
        return delay;
    }

    synchronized void reset() {
        nextDelayMs = initialDelayMs;
        nextAttemptAt = Instant.MIN;
    }
}
