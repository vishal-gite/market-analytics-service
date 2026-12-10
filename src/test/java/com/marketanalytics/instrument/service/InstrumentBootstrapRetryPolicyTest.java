package com.marketanalytics.instrument.service;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InstrumentBootstrapRetryPolicyTest {

    @Test
    void doublesRetryDelayUpToMaximumAndResetsAfterSuccess() {
        InstrumentBootstrapRetryPolicy policy = new InstrumentBootstrapRetryPolicy(1_000, 4_000);
        Instant start = Instant.parse("2026-11-11T00:00:00Z");

        assertTrue(policy.isDue(start));
        assertEquals(1_000, policy.scheduleNext(start));
        assertFalse(policy.isDue(start.plusMillis(999)));
        assertTrue(policy.isDue(start.plusMillis(1_000)));
        assertEquals(2_000, policy.scheduleNext(start.plusMillis(1_000)));
        assertEquals(4_000, policy.scheduleNext(start.plusMillis(3_000)));
        assertEquals(4_000, policy.scheduleNext(start.plusMillis(7_000)));
        assertFalse(policy.isDue(start.plusMillis(10_999)));
        assertTrue(policy.isDue(start.plusMillis(11_000)));

        policy.reset();
        assertTrue(policy.isDue(start));
        assertEquals(1_000, policy.scheduleNext(start));
    }
}
