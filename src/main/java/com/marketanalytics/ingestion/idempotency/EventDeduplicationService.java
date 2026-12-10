package com.marketanalytics.ingestion.idempotency;

import com.marketanalytics.ingestion.config.AnalyticsKafkaProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Two-tier (L1 In-Memory + L2 Redis) idempotency service for deduplicating incoming Kafka event IDs.
 * Ensures an eventId is marked processed ONLY after downstream state mutation succeeds.
 */
@Service
public class EventDeduplicationService implements ProcessedEventRegistry {

    private static final Logger log = LoggerFactory.getLogger(EventDeduplicationService.class);
    private static final String REDIS_DEDUP_PREFIX = "analytics:ingestion:dedup:";
    private static final int MAX_IN_MEMORY_ENTRIES = 131_072;

    private final StringRedisTemplate redisTemplate;
    private final Duration defaultTtl;
    private final ConcurrentHashMap<UUID, Instant> l1ProcessedMap = new ConcurrentHashMap<>(65536);
    private final Queue<UUID> l1EvictionOrder = new ConcurrentLinkedQueue<>();

    public EventDeduplicationService(
            StringRedisTemplate redisTemplate,
            AnalyticsKafkaProperties kafkaProperties
    ) {
        this.redisTemplate = redisTemplate;
        long ttlHours = kafkaProperties != null ? kafkaProperties.deduplicationTtlHours() : 24L;
        this.defaultTtl = Duration.ofHours(Math.max(1L, ttlHours));
    }

    @Override
    public boolean isAlreadyProcessed(UUID eventId) {
        if (eventId == null) {
            return false;
        }
        Instant expiry = l1ProcessedMap.get(eventId);
        if (expiry != null) {
            if (Instant.now().isBefore(expiry)) {
                return true;
            }
            l1ProcessedMap.remove(eventId);
        }

        if (redisTemplate != null) {
            try {
                Boolean exists = redisTemplate.hasKey(REDIS_DEDUP_PREFIX + eventId);
                if (Boolean.TRUE.equals(exists)) {
                    putInL1(eventId, Instant.now().plus(defaultTtl));
                    return true;
                }
            } catch (Exception e) {
                log.debug("Redis deduplication lookup fallback to L1 memory for eventId={}: {}", eventId, e.getMessage());
            }
        }
        return false;
    }

    @Override
    public void markProcessed(UUID eventId, Duration ttl) {
        if (eventId == null) {
            return;
        }
        Duration effectiveTtl = (ttl != null && !ttl.isNegative() && !ttl.isZero()) ? ttl : defaultTtl;
        putInL1(eventId, Instant.now().plus(effectiveTtl));

        if (redisTemplate != null) {
            try {
                redisTemplate.opsForValue().set(
                        REDIS_DEDUP_PREFIX + eventId,
                        String.valueOf(Instant.now().toEpochMilli()),
                        effectiveTtl
                );
            } catch (Exception e) {
                log.debug("Non-fatal Redis deduplication write failure for eventId={} (preserved in L1 memory): {}",
                        eventId, e.getMessage());
            }
        }
    }

    public void markProcessedWithDefaultTtl(UUID eventId) {
        markProcessed(eventId, defaultTtl);
    }

    @Override
    public void evict(UUID eventId) {
        if (eventId == null) {
            return;
        }
        l1ProcessedMap.remove(eventId);
        if (redisTemplate != null) {
            try {
                redisTemplate.delete(REDIS_DEDUP_PREFIX + eventId);
            } catch (Exception ignored) {
            }
        }
    }

    private void putInL1(UUID eventId, Instant expiresAt) {
        if (l1ProcessedMap.put(eventId, expiresAt) == null) {
            l1EvictionOrder.offer(eventId);
            while (l1ProcessedMap.size() > MAX_IN_MEMORY_ENTRIES) {
                UUID oldest = l1EvictionOrder.poll();
                if (oldest == null) {
                    break;
                }
                l1ProcessedMap.remove(oldest);
            }
        }
    }
}