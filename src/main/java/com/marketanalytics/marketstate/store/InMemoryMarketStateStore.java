package com.marketanalytics.marketstate.store;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Primary high-throughput in-memory MarketStateStore backed by non-blocking ConcurrentHashMaps.
 */
@Component
@Primary
public class InMemoryMarketStateStore implements MarketStateStore {

    private record ChainKey(String underlying, LocalDate expiry) {}

    private final ConcurrentHashMap<Long, InstrumentQuoteState> quotesByToken = new ConcurrentHashMap<>(8192);
    private final ConcurrentHashMap<String, InstrumentQuoteState> quotesByDerivativeKey = new ConcurrentHashMap<>(8192);

    private final ConcurrentHashMap<String, UnderlyingMarketState> underlyingsBySymbol = new ConcurrentHashMap<>(16);
    private final ConcurrentHashMap<Long, UnderlyingMarketState> underlyingsByToken = new ConcurrentHashMap<>(16);

    private final ConcurrentHashMap<Long, OptionMarketState> optionsByToken = new ConcurrentHashMap<>(8192);
    private final ConcurrentHashMap<String, OptionMarketState> optionsByDerivativeKey = new ConcurrentHashMap<>(8192);
    private final ConcurrentHashMap<ChainKey, Map<Long, OptionMarketState>> optionsByChain = new ConcurrentHashMap<>(128);

    private final ConcurrentHashMap<Long, FuturesMarketState> futuresByToken = new ConcurrentHashMap<>(256);
    private final ConcurrentHashMap<String, Map<LocalDate, FuturesMarketState>> futuresByUnderlying = new ConcurrentHashMap<>(16);

    @Override
    public void putUnderlyingState(UnderlyingMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(state.underlyingSymbol());
        underlyingsBySymbol.put(normSymbol, state);
        underlyingsBySymbol.put(state.tradingSymbol().toUpperCase(), state);
        underlyingsByToken.put(state.instrumentToken(), state);
        quotesByToken.put(state.instrumentToken(), state.quoteState());
        quotesByDerivativeKey.put(state.identity().canonicalDerivativeKey(), state.quoteState());
    }

    @Override
    public void putOptionState(OptionMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(state.underlyingSymbol());
        optionsByToken.put(state.instrumentToken(), state);
        optionsByDerivativeKey.put(state.identity().canonicalDerivativeKey(), state);
        quotesByToken.put(state.instrumentToken(), state.quoteState());
        quotesByDerivativeKey.put(state.identity().canonicalDerivativeKey(), state.quoteState());

        ChainKey chainKey = new ChainKey(normUnderlying, state.expiryDate());
        optionsByChain.computeIfAbsent(chainKey, k -> new ConcurrentHashMap<>())
                .put(state.instrumentToken(), state);
    }

    @Override
    public void putFuturesState(FuturesMarketState state) {
        Objects.requireNonNull(state, "state cannot be null");
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(state.underlyingSymbol());
        futuresByToken.put(state.instrumentToken(), state);
        quotesByToken.put(state.instrumentToken(), state.quoteState());
        quotesByDerivativeKey.put(state.identity().canonicalDerivativeKey(), state.quoteState());

        futuresByUnderlying.computeIfAbsent(normUnderlying, k -> new ConcurrentHashMap<>())
                .put(state.expiryDate(), state);
    }

    @Override
    public Optional<InstrumentQuoteState> findQuoteByToken(long instrumentToken) {
        return Optional.ofNullable(quotesByToken.get(instrumentToken));
    }

    @Override
    public Optional<InstrumentQuoteState> findQuoteByIdentity(InstrumentIdentity identity) {
        if (identity == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(quotesByDerivativeKey.get(identity.canonicalDerivativeKey()));
    }

    @Override
    public Optional<UnderlyingMarketState> findUnderlyingState(String underlyingSymbol) {
        if (underlyingSymbol == null || underlyingSymbol.isBlank()) {
            return Optional.empty();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        UnderlyingMarketState byNorm = underlyingsBySymbol.get(norm);
        if (byNorm != null) {
            return Optional.of(byNorm);
        }
        return Optional.ofNullable(underlyingsBySymbol.get(underlyingSymbol.trim().toUpperCase()));
    }

    @Override
    public Optional<OptionMarketState> findOptionStateByToken(long instrumentToken) {
        return Optional.ofNullable(optionsByToken.get(instrumentToken));
    }

    @Override
    public Optional<OptionMarketState> findOptionStateByIdentity(InstrumentIdentity identity) {
        if (identity == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(optionsByDerivativeKey.get(identity.canonicalDerivativeKey()));
    }

    @Override
    public List<OptionMarketState> findOptionStatesByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Map<Long, OptionMarketState> chainMap = optionsByChain.get(new ChainKey(norm, expiryDate));
        if (chainMap == null || chainMap.isEmpty()) {
            return List.of();
        }
        return chainMap.values().stream()
                .sorted(Comparator.comparing(OptionMarketState::strikePrice)
                        .thenComparing(o -> o.optionType().name()))
                .toList();
    }

    @Override
    public Optional<FuturesMarketState> findFuturesStateByToken(long instrumentToken) {
        return Optional.ofNullable(futuresByToken.get(instrumentToken));
    }

    @Override
    public List<FuturesMarketState> findFuturesStatesByUnderlying(String underlyingSymbol) {
        if (underlyingSymbol == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Map<LocalDate, FuturesMarketState> map = futuresByUnderlying.get(norm);
        if (map == null || map.isEmpty()) {
            return List.of();
        }
        return map.values().stream()
                .sorted(Comparator.comparing(FuturesMarketState::expiryDate))
                .toList();
    }

    @Override
    public Optional<FuturesMarketState> findFuturesStateByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Optional.empty();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Map<LocalDate, FuturesMarketState> map = futuresByUnderlying.get(norm);
        return map != null ? Optional.ofNullable(map.get(expiryDate)) : Optional.empty();
    }

    @Override
    public Collection<UnderlyingMarketState> getAllUnderlyingStates() {
        return Collections.unmodifiableCollection(underlyingsByToken.values());
    }

    @Override
    public Collection<OptionMarketState> getAllOptionStates() {
        return Collections.unmodifiableCollection(optionsByToken.values());
    }

    @Override
    public Collection<FuturesMarketState> getAllFuturesStates() {
        return Collections.unmodifiableCollection(futuresByToken.values());
    }

    @Override
    public void clearAll() {
        quotesByToken.clear();
        quotesByDerivativeKey.clear();
        underlyingsBySymbol.clear();
        underlyingsByToken.clear();
        optionsByToken.clear();
        optionsByDerivativeKey.clear();
        optionsByChain.clear();
        futuresByToken.clear();
        futuresByUnderlying.clear();
    }
}