package com.marketanalytics.marketstate.store;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Redis-backed MarketStateStore for cross-instance state sharing and crash recovery warm-up.
 */
@Component("redisMarketStateStore")
public class RedisMarketStateStore implements MarketStateStore {

    private static final Logger log = LoggerFactory.getLogger(RedisMarketStateStore.class);

    private static final String HASH_UNDERLYINGS = "analytics:state:underlyings";
    private static final String HASH_OPTIONS = "analytics:state:options";
    private static final String HASH_FUTURES = "analytics:state:futures";
    private static final String KEY_QUOTE_PREFIX = "analytics:state:quote:";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Duration stateTtl;

    public RedisMarketStateStore(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            @Value("${analytics.marketstate.redis-ttl-hours:18}") long ttlHours
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.stateTtl = Duration.ofHours(Math.max(1L, ttlHours));
    }

    @Override
    public void putUnderlyingState(UnderlyingMarketState state) {
        if (state == null) return;
        try {
            String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(state.underlyingSymbol());
            String json = objectMapper.writeValueAsString(state);
            redisTemplate.opsForHash().put(HASH_UNDERLYINGS, normSymbol, json);
            redisTemplate.expire(HASH_UNDERLYINGS, stateTtl);
            writeQuoteByToken(state.instrumentToken(), state.quoteState());
        } catch (Exception e) {
            log.debug("Non-fatal Redis write failure for underlying {}: {}", state.underlyingSymbol(), e.getMessage());
        }
    }

    @Override
    public void putOptionState(OptionMarketState state) {
        if (state == null) return;
        try {
            String json = objectMapper.writeValueAsString(state);
            redisTemplate.opsForHash().put(HASH_OPTIONS, String.valueOf(state.instrumentToken()), json);
            redisTemplate.expire(HASH_OPTIONS, stateTtl);
            writeQuoteByToken(state.instrumentToken(), state.quoteState());
        } catch (Exception e) {
            log.debug("Non-fatal Redis write failure for option token {}: {}", state.instrumentToken(), e.getMessage());
        }
    }

    @Override
    public void putFuturesState(FuturesMarketState state) {
        if (state == null) return;
        try {
            String json = objectMapper.writeValueAsString(state);
            redisTemplate.opsForHash().put(HASH_FUTURES, String.valueOf(state.instrumentToken()), json);
            redisTemplate.expire(HASH_FUTURES, stateTtl);
            writeQuoteByToken(state.instrumentToken(), state.quoteState());
        } catch (Exception e) {
            log.debug("Non-fatal Redis write failure for futures token {}: {}", state.instrumentToken(), e.getMessage());
        }
    }

    private void writeQuoteByToken(long token, InstrumentQuoteState quoteState) {
        try {
            String key = KEY_QUOTE_PREFIX + token;
            String json = objectMapper.writeValueAsString(quoteState);
            redisTemplate.opsForValue().set(key, json, stateTtl);
        } catch (Exception e) {
            log.debug("Non-fatal Redis quote write failure for token {}: {}", token, e.getMessage());
        }
    }

    @Override
    public Optional<InstrumentQuoteState> findQuoteByToken(long instrumentToken) {
        try {
            String json = redisTemplate.opsForValue().get(KEY_QUOTE_PREFIX + instrumentToken);
            if (json == null || json.isBlank()) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(json, InstrumentQuoteState.class));
        } catch (Exception e) {
            log.debug("Failed reading quote from Redis for token {}: {}", instrumentToken, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public Optional<InstrumentQuoteState> findQuoteByIdentity(InstrumentIdentity identity) {
        if (identity == null) return Optional.empty();
        return findOptionStateByIdentity(identity).map(OptionMarketState::quoteState);
    }

    @Override
    public Optional<UnderlyingMarketState> findUnderlyingState(String underlyingSymbol) {
        if (underlyingSymbol == null || underlyingSymbol.isBlank()) return Optional.empty();
        try {
            String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
            Object raw = redisTemplate.opsForHash().get(HASH_UNDERLYINGS, norm);
            if (raw == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(raw.toString(), UnderlyingMarketState.class));
        } catch (Exception e) {
            log.debug("Failed reading underlying state from Redis for {}: {}", underlyingSymbol, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public Optional<OptionMarketState> findOptionStateByToken(long instrumentToken) {
        try {
            Object raw = redisTemplate.opsForHash().get(HASH_OPTIONS, String.valueOf(instrumentToken));
            if (raw == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(raw.toString(), OptionMarketState.class));
        } catch (Exception e) {
            log.debug("Failed reading option state from Redis for token {}: {}", instrumentToken, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public Optional<OptionMarketState> findOptionStateByIdentity(InstrumentIdentity identity) {
        if (identity == null) return Optional.empty();
        return getAllOptionStates().stream()
                .filter(o -> o.identity().isSameContractAcrossVersions(identity))
                .findFirst();
    }

    @Override
    public List<OptionMarketState> findOptionStatesByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) return List.of();
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return getAllOptionStates().stream()
                .filter(o -> o.underlyingSymbol().equalsIgnoreCase(norm) && o.expiryDate().equals(expiryDate))
                .sorted(Comparator.comparing(OptionMarketState::strikePrice))
                .toList();
    }

    @Override
    public Optional<FuturesMarketState> findFuturesStateByToken(long instrumentToken) {
        try {
            Object raw = redisTemplate.opsForHash().get(HASH_FUTURES, String.valueOf(instrumentToken));
            if (raw == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(raw.toString(), FuturesMarketState.class));
        } catch (Exception e) {
            log.debug("Failed reading futures state from Redis for token {}: {}", instrumentToken, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public List<FuturesMarketState> findFuturesStatesByUnderlying(String underlyingSymbol) {
        if (underlyingSymbol == null) return List.of();
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return getAllFuturesStates().stream()
                .filter(f -> f.underlyingSymbol().equalsIgnoreCase(norm))
                .sorted(Comparator.comparing(FuturesMarketState::expiryDate))
                .toList();
    }

    @Override
    public Optional<FuturesMarketState> findFuturesStateByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) return Optional.empty();
        return findFuturesStatesByUnderlying(underlyingSymbol).stream()
                .filter(f -> f.expiryDate().equals(expiryDate))
                .findFirst();
    }

    @Override
    public Collection<UnderlyingMarketState> getAllUnderlyingStates() {
        List<UnderlyingMarketState> result = new ArrayList<>();
        try {
            Map<Object, Object> entries = redisTemplate.opsForHash().entries(HASH_UNDERLYINGS);
            for (Object raw : entries.values()) {
                result.add(objectMapper.readValue(raw.toString(), UnderlyingMarketState.class));
            }
        } catch (Exception e) {
            log.warn("Could not load underlying states from Redis during recovery: {}", e.getMessage());
        }
        return result;
    }

    @Override
    public Collection<OptionMarketState> getAllOptionStates() {
        List<OptionMarketState> result = new ArrayList<>();
        try {
            Map<Object, Object> entries = redisTemplate.opsForHash().entries(HASH_OPTIONS);
            for (Object raw : entries.values()) {
                result.add(objectMapper.readValue(raw.toString(), OptionMarketState.class));
            }
        } catch (Exception e) {
            log.warn("Could not load option states from Redis during recovery: {}", e.getMessage());
        }
        return result;
    }

    @Override
    public Collection<FuturesMarketState> getAllFuturesStates() {
        List<FuturesMarketState> result = new ArrayList<>();
        try {
            Map<Object, Object> entries = redisTemplate.opsForHash().entries(HASH_FUTURES);
            for (Object raw : entries.values()) {
                result.add(objectMapper.readValue(raw.toString(), FuturesMarketState.class));
            }
        } catch (Exception e) {
            log.warn("Could not load futures states from Redis during recovery: {}", e.getMessage());
        }
        return result;
    }

    @Override
    public void clearAll() {
        try {
            redisTemplate.delete(List.of(HASH_UNDERLYINGS, HASH_OPTIONS, HASH_FUTURES));
        } catch (Exception e) {
            log.warn("Failed clearing Redis market state hashes: {}", e.getMessage());
        }
    }
}