package com.marketanalytics.publishing.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.Map;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

class RedisAnalyticsSnapshotStoreTest {

    private StringRedisTemplate redis;
    private ValueOperations<String, String> values;
    private RedisAnalyticsSnapshotStore store;
    private AtomicReference<Object[]> lastScriptArguments;
    private AtomicLong scriptResult;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        lastScriptArguments = new AtomicReference<>();
        scriptResult = new AtomicLong(1L);
        doAnswer(invocation -> {
            lastScriptArguments.set(Arrays.copyOfRange(invocation.getArguments(), 2, invocation.getArguments().length));
            return scriptResult.get();
        }).when(redis).execute(any(RedisScript.class), anyList(), any(Object[].class));
        store = new RedisAnalyticsSnapshotStore(redis, new ObjectMapper(), 24);
    }

    @Test
    void missingMarkerUsesLegacySnapshotTimestampToRejectOlderWrite() {
        String oldSnapshot = "{\"marketAsOfTimestamp\":\"2026-11-10T09:30:02Z\"}";
        when(values.get("analytics:snapshot:options:market-asof")).thenReturn(null);
        when(values.get("analytics:snapshot:options")).thenReturn(oldSnapshot);
        scriptResult.set(0L);

        store.saveSnapshot("options", snapshot("2026-11-10T09:30:01Z"));

        Object[] args = lastScriptArguments.get();
        Instant current = Instant.parse("2026-11-10T09:30:02Z");
        Instant incoming = Instant.parse("2026-11-10T09:30:01Z");
        assertEquals(Long.toString(current.getEpochSecond()), args[4]);
        assertEquals(Integer.toString(current.getNano()), args[5]);
        assertEquals(Long.toString(incoming.getEpochSecond()), args[2]);
        assertEquals(Integer.toString(incoming.getNano()), args[3]);
        assertEquals("", args[0]);
        assertEquals(oldSnapshot, args[1]);
    }

    @Test
    void newerWriteCarriesParsedLegacyTimestampForAtomicOrdering() {
        String oldSnapshot = "{\"marketAsOfTimestamp\":\"2026-11-10T09:30:01Z\"}";
        when(values.get("analytics:snapshot:options:market-asof")).thenReturn(null);
        when(values.get("analytics:snapshot:options")).thenReturn(oldSnapshot);

        store.saveSnapshot("options", snapshot("2026-11-10T09:30:02Z"));

        Object[] args = lastScriptArguments.get();
        long incomingSeconds = Long.parseLong(args[2].toString());
        int incomingNanos = Integer.parseInt(args[3].toString());
        long currentSeconds = Long.parseLong(args[4].toString());
        int currentNanos = Integer.parseInt(args[5].toString());
        assertTrue(incomingSeconds > currentSeconds
                || (incomingSeconds == currentSeconds && incomingNanos > currentNanos));
        assertEquals(oldSnapshot, args[1]);
    }

    @Test
    void malformedMarkerFallsBackToKnownLegacySnapshotTimestamp() {
        String oldSnapshot = "{\"marketAsOfTimestamp\":\"2026-11-10T09:30:01Z\"}";
        when(values.get("analytics:snapshot:options:market-asof")).thenReturn("broken-marker");
        when(values.get("analytics:snapshot:options")).thenReturn(oldSnapshot);

        store.saveSnapshot("options", snapshot("2026-11-10T09:30:02Z"));

        Object[] args = lastScriptArguments.get();
        assertEquals("broken-marker", args[0]);
        assertEquals(oldSnapshot, args[1]);
        Instant known = Instant.parse("2026-11-10T09:30:01Z");
        assertEquals(Long.toString(known.getEpochSecond()), args[4]);
        assertEquals(Integer.toString(known.getNano()), args[5]);
    }

    @Test
    void malformedLegacySnapshotDoesNotPreventAValidTimestampedWrite() {
        when(values.get("analytics:snapshot:options:market-asof")).thenReturn("not-a-marker");
        when(values.get("analytics:snapshot:options")).thenReturn("{malformed json");

        store.saveSnapshot("options", snapshot("2026-11-10T09:30:02Z"));

        Object[] args = lastScriptArguments.get();
        assertEquals("not-a-marker", args[0]);
        assertEquals("{malformed json", args[1]);
        assertEquals("", args[4]);
    }

    @Test
    void missingIncomingTimestampCannotOverwriteAnExistingSnapshot() {
        when(values.get("analytics:snapshot:options:market-asof")).thenReturn(null);
        when(values.get("analytics:snapshot:options")).thenReturn("{\"legacy\":true}");
        scriptResult.set(0L);

        store.saveSnapshot("options", Map.of("legacy", true));

        assertEquals("", lastScriptArguments.get()[2]);
        assertEquals("{\"legacy\":true}", lastScriptArguments.get()[1]);
    }

    private Map<String, String> snapshot(String timestamp) {
        return Map.of("marketAsOfTimestamp", timestamp);
    }
}
