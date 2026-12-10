package com.marketanalytics.publishing.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Component
public class RedisAnalyticsSnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(RedisAnalyticsSnapshotStore.class);
    private static final String KEY_PREFIX = "analytics:snapshot:";
    private static final DefaultRedisScript<Long> SAVE_IF_NOT_OLDER_SCRIPT = new DefaultRedisScript<>("""
            local currentMarker = redis.call('GET', KEYS[2]) or ''
            local currentSnapshot = redis.call('GET', KEYS[1]) or ''
            if currentMarker ~= ARGV[1] or currentSnapshot ~= ARGV[2] then
              return -1
            end
            if ARGV[3] == '' then
              if currentMarker ~= '' or currentSnapshot ~= '' then
                return 0
              end
              redis.call('SET', KEYS[1], ARGV[7], 'PX', ARGV[8])
              return 1
            end
            local currentSeconds = tonumber(ARGV[5])
            local currentNanos = tonumber(ARGV[6])
            local incomingSeconds = tonumber(ARGV[3])
            local incomingNanos = tonumber(ARGV[4])
            if currentSeconds and
              (currentSeconds > incomingSeconds or
              (currentSeconds == incomingSeconds and currentNanos > incomingNanos)) then
              return 0
            end
            redis.call('SET', KEYS[1], ARGV[7], 'PX', ARGV[8])
            redis.call('SET', KEYS[2], ARGV[3] .. ':' .. ARGV[4], 'PX', ARGV[8])
            return 1
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Duration ttl;

    public RedisAnalyticsSnapshotStore(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            @Value("${analytics.publishing.redis-ttl-hours:24}") long ttlHours
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.ttl = Duration.ofHours(Math.max(1L, ttlHours));
    }

    public void saveSnapshot(String entityKey, Object snapshot) {
        if (entityKey == null || snapshot == null) return;
        final String json;
        try {
            json = objectMapper.writeValueAsString(snapshot);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed serializing analytics snapshot for Redis", e);
        }
        try {
            JsonNode timestampNode = marketAsOfTimestampNode(snapshot);
            Instant incomingTimestamp = parseTimestamp(timestampNode);
            if (!timestampNode.isMissingNode() && !timestampNode.isNull() && incomingTimestamp == null) {
                log.warn("Skipping analytics cache update for key {} because its market-as-of timestamp is invalid",
                        entityKey);
                return;
            }

            String snapshotKey = KEY_PREFIX + entityKey;
            String markerKey = snapshotKey + ":market-asof";
            for (int attempt = 0; attempt < 3; attempt++) {
                String existingMarker = redisTemplate.opsForValue().get(markerKey);
                String existingJson = redisTemplate.opsForValue().get(snapshotKey);
                Instant knownCurrentTimestamp = parseMarker(existingMarker);
                Instant legacyTimestamp = parseSnapshotTimestamp(existingJson);
                if (legacyTimestamp != null
                        && (knownCurrentTimestamp == null || legacyTimestamp.isAfter(knownCurrentTimestamp))) {
                    knownCurrentTimestamp = legacyTimestamp;
                }

                Long saved = redisTemplate.execute(
                        SAVE_IF_NOT_OLDER_SCRIPT,
                        List.of(snapshotKey, markerKey),
                        existingMarker != null ? existingMarker : "",
                        existingJson != null ? existingJson : "",
                        incomingTimestamp != null ? Long.toString(incomingTimestamp.getEpochSecond()) : "",
                        incomingTimestamp != null ? Integer.toString(incomingTimestamp.getNano()) : "",
                        knownCurrentTimestamp != null ? Long.toString(knownCurrentTimestamp.getEpochSecond()) : "",
                        knownCurrentTimestamp != null ? Integer.toString(knownCurrentTimestamp.getNano()) : "",
                        json,
                        Long.toString(ttl.toMillis())
                );
                if (saved == null || saved != -1L) {
                    if (saved != null && saved == 0L && incomingTimestamp != null) {
                        log.debug("Skipping stale analytics cache update for key {} at market-as-of {}",
                                entityKey, incomingTimestamp);
                    }
                    return;
                }
            }
            log.warn("Redis analytics cache changed concurrently during three ordered write attempts for key {}",
                    entityKey);
        } catch (DataAccessException e) {
            log.warn("Redis cache write failed for analytics snapshot key {}; durable persistence/outbox remain authoritative",
                    entityKey, e);
        }
    }

    private Instant parseMarker(String marker) {
        if (marker == null || marker.isBlank()) {
            return null;
        }
        int separator = marker.indexOf(':');
        if (separator <= 0 || separator == marker.length() - 1) {
            return null;
        }
        try {
            long seconds = Long.parseLong(marker.substring(0, separator));
            long nanos = Long.parseLong(marker.substring(separator + 1));
            if (nanos < 0 || nanos >= 1_000_000_000L) {
                return null;
            }
            return Instant.ofEpochSecond(seconds, nanos);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private Instant parseSnapshotTimestamp(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return parseTimestamp(marketAsOfTimestampNode(objectMapper.readTree(json)));
        } catch (JsonProcessingException e) {
            log.debug("Ignoring malformed legacy analytics snapshot while ordering Redis write", e);
            return null;
        }
    }

    private Instant parseTimestamp(JsonNode timestampNode) {
        if (timestampNode == null || !timestampNode.isTextual()) {
            return null;
        }
        try {
            return Instant.parse(timestampNode.asText());
        } catch (RuntimeException e) {
            return null;
        }
    }

    private JsonNode marketAsOfTimestampNode(Object snapshot) {
        return marketAsOfTimestampNode(objectMapper.valueToTree(snapshot));
    }

    private JsonNode marketAsOfTimestampNode(JsonNode root) {
        JsonNode timestamp = root.path("metadata").path("marketAsOfTimestamp");
        if (timestamp.isMissingNode() || timestamp.isNull()) {
            timestamp = root.path("marketAsOfTimestamp");
        }
        return timestamp;
    }

    public <T> Optional<T> getSnapshot(String entityKey, Class<T> clazz) {
        if (entityKey == null) return Optional.empty();
        final String json;
        try {
            json = redisTemplate.opsForValue().get(KEY_PREFIX + entityKey);
            if (json == null || json.isBlank()) {
                return Optional.empty();
            }
        } catch (DataAccessException e) {
            log.warn("Redis cache read failed for analytics snapshot key {}", entityKey, e);
            return Optional.empty();
        }
        try {
            return Optional.of(objectMapper.readValue(json, clazz));
        } catch (JsonProcessingException e) {
            log.warn("Discarding malformed Redis analytics snapshot for key {}", entityKey, e);
            return Optional.empty();
        }
    }
}