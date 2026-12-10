package com.marketanalytics.instrument.registry;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe, atomic in-memory registry for active instruments and quarantined tokens.
 */
@Component
public class InMemoryInstrumentRegistry implements InstrumentRegistry {

    private static final Logger log = LoggerFactory.getLogger(InMemoryInstrumentRegistry.class);

    private record OptionChainKey(String underlying, LocalDate expiry) {}

    private record CatalogState(
            InstrumentMasterVersion masterVersion,
            Map<Long, AnalyticsInstrument> byToken,
            Map<String, AnalyticsInstrument> byBusinessKey,
            Map<String, AnalyticsInstrument> byDerivativeKey,
            Map<String, AnalyticsInstrument> byExchangeSymbol,
            Map<String, UnderlyingMetadata> byUnderlyingSymbol,
            Map<OptionChainKey, List<OptionContractMetadata>> optionsByChain,
            Map<OptionChainKey, NavigableSet<BigDecimal>> strikesByChain,
            Map<String, List<LocalDate>> optionExpiriesByUnderlying,
            Map<String, List<FuturesContractMetadata>> futuresByUnderlying,
            Map<String, List<LocalDate>> futuresExpiriesByUnderlying
    ) {
        static CatalogState empty() {
            return new CatalogState(
                    null,
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of()
            );
        }
    }

    private final AtomicReference<CatalogState> activeCatalog = new AtomicReference<>(CatalogState.empty());
    private final ConcurrentHashMap<Long, QuarantinedTokenRecord> quarantinedTokens = new ConcurrentHashMap<>();

    @Override
    public Optional<InstrumentMasterVersion> getActiveMasterVersion() {
        return Optional.ofNullable(activeCatalog.get().masterVersion());
    }

    @Override
    public Optional<AnalyticsInstrument> findByToken(long instrumentToken) {
        return Optional.ofNullable(activeCatalog.get().byToken().get(instrumentToken));
    }

    @Override
    public Optional<AnalyticsInstrument> findByIdentity(InstrumentIdentity identity) {
        if (identity == null) {
            return Optional.empty();
        }
        CatalogState state = activeCatalog.get();
        AnalyticsInstrument byBusKey = state.byBusinessKey().get(identity.canonicalBusinessKey());
        if (byBusKey != null) {
            return Optional.of(byBusKey);
        }
        return Optional.ofNullable(state.byDerivativeKey().get(identity.canonicalDerivativeKey()));
    }

    @Override
    public Optional<AnalyticsInstrument> findByTradingSymbol(String exchange, String tradingSymbol) {
        if (tradingSymbol == null || tradingSymbol.isBlank()) {
            return Optional.empty();
        }
        String cleanExchange = (exchange == null || exchange.isBlank()) ? "NFO" : exchange.trim().toUpperCase();
        String key = cleanExchange + ":" + tradingSymbol.trim().toUpperCase();
        return Optional.ofNullable(activeCatalog.get().byExchangeSymbol().get(key));
    }

    @Override
    public Optional<UnderlyingMetadata> findUnderlying(String underlyingSymbol) {
        if (underlyingSymbol == null || underlyingSymbol.isBlank()) {
            return Optional.empty();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return Optional.ofNullable(activeCatalog.get().byUnderlyingSymbol().get(norm));
    }

    @Override
    public List<LocalDate> getOptionExpiries(String underlyingSymbol) {
        if (underlyingSymbol == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return activeCatalog.get().optionExpiriesByUnderlying().getOrDefault(norm, List.of());
    }

    @Override
    public List<LocalDate> getFuturesExpiries(String underlyingSymbol) {
        if (underlyingSymbol == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return activeCatalog.get().futuresExpiriesByUnderlying().getOrDefault(norm, List.of());
    }

    @Override
    public NavigableSet<BigDecimal> getAvailableStrikes(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Collections.emptyNavigableSet();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        NavigableSet<BigDecimal> strikes = activeCatalog.get().strikesByChain().get(new OptionChainKey(norm, expiryDate));
        return strikes != null ? Collections.unmodifiableNavigableSet(strikes) : Collections.emptyNavigableSet();
    }

    @Override
    public Optional<OptionContractMetadata> findOptionContract(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionContractMetadata.OptionType optionType
    ) {
        if (underlyingSymbol == null || expiryDate == null || strikePrice == null || optionType == null) {
            return Optional.empty();
        }
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        BigDecimal normStrike = strikePrice.stripTrailingZeros();
        String derivativeKey = normUnderlying + "|" + expiryDate + "|" + normStrike.toPlainString() + "|" + optionType.name() + "|NFO";

        CatalogState state = activeCatalog.get();
        AnalyticsInstrument direct = state.byDerivativeKey().get(derivativeKey);
        if (direct instanceof OptionContractMetadata opt) {
            return Optional.of(opt);
        }

        // Fallback scan in chain if exchange differs from NFO
        List<OptionContractMetadata> chain = state.optionsByChain().getOrDefault(new OptionChainKey(normUnderlying, expiryDate), List.of());
        for (OptionContractMetadata opt : chain) {
            if (opt.optionType() == optionType && opt.strikePrice().compareTo(normStrike) == 0) {
                return Optional.of(opt);
            }
        }
        return Optional.empty();
    }

    @Override
    public List<OptionContractMetadata> findOptionsByUnderlyingAndExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return activeCatalog.get().optionsByChain().getOrDefault(new OptionChainKey(norm, expiryDate), List.of());
    }

    @Override
    public List<FuturesContractMetadata> findFuturesByUnderlying(String underlyingSymbol) {
        if (underlyingSymbol == null) {
            return List.of();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return activeCatalog.get().futuresByUnderlying().getOrDefault(norm, List.of());
    }

    @Override
    public Optional<FuturesContractMetadata> findFuturesByUnderlyingAndExpiry(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Optional.empty();
        }
        for (FuturesContractMetadata fut : findFuturesByUnderlying(underlyingSymbol)) {
            if (fut.expiryDate().equals(expiryDate)) {
                return Optional.of(fut);
            }
        }
        return Optional.empty();
    }

    @Override
    public Collection<AnalyticsInstrument> getAllActiveInstruments() {
        return activeCatalog.get().byToken().values();
    }

    @Override
    public synchronized void replaceActiveCatalog(
            InstrumentMasterVersion masterVersion,
            Collection<AnalyticsInstrument> instruments
    ) {
        Objects.requireNonNull(masterVersion, "masterVersion cannot be null");
        Objects.requireNonNull(instruments, "instruments cannot be null");

        CatalogState newState = buildCatalogState(masterVersion, instruments);
        activeCatalog.set(newState);

        // Clear any previously quarantined tokens that are now officially resolved in the new catalog
        for (Long resolvedToken : newState.byToken().keySet()) {
            quarantinedTokens.remove(resolvedToken);
        }

        log.info("Activated Instrument Registry catalog [versionId={}, versionNumber={}]: total={}, underlyings={}, optionChains={}, futuresUnderlyings={}",
                masterVersion.versionId(),
                masterVersion.versionNumber(),
                newState.byToken().size(),
                newState.byUnderlyingSymbol().size(),
                newState.optionsByChain().size(),
                newState.futuresByUnderlying().size());
    }

    @Override
    public synchronized void registerInstrument(AnalyticsInstrument instrument) {
        Objects.requireNonNull(instrument, "instrument cannot be null");
        CatalogState current = activeCatalog.get();
        InstrumentMasterVersion version = current.masterVersion() != null
                ? current.masterVersion()
                : new InstrumentMasterVersion(
                instrument.masterVersionId(),
                1L,
                "AD_HOC",
                "ACTIVE",
                current.byToken().size() + 1,
                0,
                0,
                Instant.now(),
                Instant.now(),
                Instant.now()
        );

        Map<Long, AnalyticsInstrument> merged = new HashMap<>(current.byToken());
        merged.put(instrument.instrumentToken(), instrument);
        activeCatalog.set(buildCatalogState(version, merged.values()));
        quarantinedTokens.remove(instrument.instrumentToken());
    }

    @Override
    public void quarantineUnknownToken(long instrumentToken, String reason) {
        Instant now = Instant.now();
        quarantinedTokens.compute(instrumentToken, (token, existing) -> {
            if (existing == null) {
                log.warn("QUARANTINED unknown instrumentToken={} (reason: {})", instrumentToken, reason);
                return new QuarantinedTokenRecord(instrumentToken, now, now, 1L, reason);
            }
            return new QuarantinedTokenRecord(
                    instrumentToken,
                    existing.firstSeenAt(),
                    now,
                    existing.observationCount() + 1L,
                    reason != null ? reason : existing.reason()
            );
        });
    }

    @Override
    public boolean isTokenQuarantined(long instrumentToken) {
        return quarantinedTokens.containsKey(instrumentToken);
    }

    @Override
    public Set<Long> getQuarantinedTokens() {
        return Collections.unmodifiableSet(quarantinedTokens.keySet());
    }

    @Override
    public Optional<QuarantinedTokenRecord> getQuarantineDetails(long instrumentToken) {
        return Optional.ofNullable(quarantinedTokens.get(instrumentToken));
    }

    private CatalogState buildCatalogState(
            InstrumentMasterVersion masterVersion,
            Collection<AnalyticsInstrument> instruments
    ) {
        Map<Long, AnalyticsInstrument> byToken = new HashMap<>(instruments.size() * 2);
        Map<String, AnalyticsInstrument> byBusinessKey = new HashMap<>(instruments.size() * 2);
        Map<String, AnalyticsInstrument> byDerivativeKey = new HashMap<>(instruments.size() * 2);
        Map<String, AnalyticsInstrument> byExchangeSymbol = new HashMap<>(instruments.size() * 2);
        Map<String, UnderlyingMetadata> byUnderlyingSymbol = new HashMap<>();
        Map<OptionChainKey, List<OptionContractMetadata>> optionsByChain = new HashMap<>();
        Map<OptionChainKey, NavigableSet<BigDecimal>> strikesByChain = new HashMap<>();
        Map<String, NavigableSet<LocalDate>> optExpirySets = new HashMap<>();
        Map<String, List<FuturesContractMetadata>> futuresByUnderlying = new HashMap<>();
        Map<String, NavigableSet<LocalDate>> futExpirySets = new HashMap<>();

        for (AnalyticsInstrument inst : instruments) {
            byToken.put(inst.instrumentToken(), inst);
            byBusinessKey.put(inst.identity().canonicalBusinessKey(), inst);
            byDerivativeKey.put(inst.identity().canonicalDerivativeKey(), inst);
            byExchangeSymbol.put(inst.exchange() + ":" + inst.tradingSymbol(), inst);

            switch (inst) {
                case UnderlyingMetadata und -> {
                    byUnderlyingSymbol.put(und.underlyingSymbol(), und);
                    byUnderlyingSymbol.put(und.tradingSymbol(), und);
                }
                case OptionContractMetadata opt -> {
                    OptionChainKey chainKey = new OptionChainKey(opt.underlyingSymbol(), opt.expiryDate());
                    optionsByChain.computeIfAbsent(chainKey, k -> new ArrayList<>()).add(opt);
                    strikesByChain.computeIfAbsent(chainKey, k -> new TreeSet<>()).add(opt.strikePrice());
                    optExpirySets.computeIfAbsent(opt.underlyingSymbol(), k -> new TreeSet<>()).add(opt.expiryDate());
                }
                case FuturesContractMetadata fut -> {
                    futuresByUnderlying.computeIfAbsent(fut.underlyingSymbol(), k -> new ArrayList<>()).add(fut);
                    futExpirySets.computeIfAbsent(fut.underlyingSymbol(), k -> new TreeSet<>()).add(fut.expiryDate());
                }
            }
        }

        Map<OptionChainKey, List<OptionContractMetadata>> immutableOptionsByChain = new HashMap<>();
        for (Map.Entry<OptionChainKey, List<OptionContractMetadata>> entry : optionsByChain.entrySet()) {
            List<OptionContractMetadata> sorted = new ArrayList<>(entry.getValue());
            sorted.sort(Comparator.comparing(OptionContractMetadata::strikePrice)
                    .thenComparing(o -> o.optionType().name()));
            immutableOptionsByChain.put(entry.getKey(), List.copyOf(sorted));
        }

        Map<OptionChainKey, NavigableSet<BigDecimal>> immutableStrikes = new HashMap<>();
        for (Map.Entry<OptionChainKey, NavigableSet<BigDecimal>> entry : strikesByChain.entrySet()) {
            immutableStrikes.put(entry.getKey(), Collections.unmodifiableNavigableSet(new TreeSet<>(entry.getValue())));
        }

        Map<String, List<LocalDate>> immutableOptExpiries = new HashMap<>();
        for (Map.Entry<String, NavigableSet<LocalDate>> entry : optExpirySets.entrySet()) {
            immutableOptExpiries.put(entry.getKey(), List.copyOf(entry.getValue()));
        }

        Map<String, List<FuturesContractMetadata>> immutableFutures = new HashMap<>();
        for (Map.Entry<String, List<FuturesContractMetadata>> entry : futuresByUnderlying.entrySet()) {
            List<FuturesContractMetadata> sorted = new ArrayList<>(entry.getValue());
            sorted.sort(Comparator.comparing(FuturesContractMetadata::expiryDate));
            immutableFutures.put(entry.getKey(), List.copyOf(sorted));
        }

        Map<String, List<LocalDate>> immutableFutExpiries = new HashMap<>();
        for (Map.Entry<String, NavigableSet<LocalDate>> entry : futExpirySets.entrySet()) {
            immutableFutExpiries.put(entry.getKey(), List.copyOf(entry.getValue()));
        }

        return new CatalogState(
                masterVersion,
                Map.copyOf(byToken),
                Map.copyOf(byBusinessKey),
                Map.copyOf(byDerivativeKey),
                Map.copyOf(byExchangeSymbol),
                Map.copyOf(byUnderlyingSymbol),
                Map.copyOf(immutableOptionsByChain),
                Map.copyOf(immutableStrikes),
                Map.copyOf(immutableOptExpiries),
                Map.copyOf(immutableFutures),
                Map.copyOf(immutableFutExpiries)
        );
    }
}