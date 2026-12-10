package com.marketanalytics.marketstate.service;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.MarketStateSnapshot;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.store.InMemoryMarketStateStore;
import com.marketanalytics.marketstate.store.RedisMarketStateStore;
import com.marketanalytics.marketstate.updater.FuturesStateUpdater;
import com.marketanalytics.marketstate.updater.FuturesStateUpdater.FuturesUpdateOutcome;
import com.marketanalytics.marketstate.updater.OptionStateUpdater;
import com.marketanalytics.marketstate.updater.OptionStateUpdater.OptionUpdateOutcome;
import com.marketanalytics.marketstate.updater.UnderlyingStateUpdater;
import com.marketanalytics.marketstate.updater.UnderlyingStateUpdater.UnderlyingUpdateOutcome;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Central application service for Module 3 (Market State Manager).
 * Coordinates thread-safe state updates, Redis persistence/recovery, and point-in-time snapshot assembly.
 */
@Service
public class MarketStateService {

    private static final Logger log = LoggerFactory.getLogger(MarketStateService.class);
    private static final int LOCK_STRIPES = 1024;

    public record StateMutationResult(
            long instrumentToken,
            boolean updated,
            AnalyticsInstrument instrument,
            InstrumentQuoteState latestQuoteState,
            String diagnosticMessage
    ) {}

    private final InstrumentRegistryService instrumentRegistryService;
    private final InMemoryMarketStateStore inMemoryStore;
    private final RedisMarketStateStore redisStore;
    private final UnderlyingStateUpdater underlyingUpdater;
    private final OptionStateUpdater optionUpdater;
    private final FuturesStateUpdater futuresUpdater;
    private final boolean redisMirrorEnabled;
    private final Object[] stripedLocks;

    public MarketStateService(
            InstrumentRegistryService instrumentRegistryService,
            InMemoryMarketStateStore inMemoryStore,
            RedisMarketStateStore redisStore,
            UnderlyingStateUpdater underlyingUpdater,
            OptionStateUpdater optionUpdater,
            FuturesStateUpdater futuresUpdater,
            @Value("${analytics.marketstate.redis-mirror-enabled:true}") boolean redisMirrorEnabled
    ) {
        this.instrumentRegistryService = instrumentRegistryService;
        this.inMemoryStore = inMemoryStore;
        this.redisStore = redisStore;
        this.underlyingUpdater = underlyingUpdater;
        this.optionUpdater = optionUpdater;
        this.futuresUpdater = futuresUpdater;
        this.redisMirrorEnabled = redisMirrorEnabled;
        this.stripedLocks = new Object[LOCK_STRIPES];
        for (int i = 0; i < LOCK_STRIPES; i++) {
            this.stripedLocks[i] = new Object();
        }
    }

    @PostConstruct
    public void recoverStateFromRedisOnStartup() {
        if (!redisMirrorEnabled) {
            return;
        }
        try {
            Collection<UnderlyingMarketState> underlyings = redisStore.getAllUnderlyingStates();
            for (UnderlyingMarketState u : underlyings) {
                inMemoryStore.putUnderlyingState(u);
            }

            Collection<FuturesMarketState> futures = redisStore.getAllFuturesStates();
            for (FuturesMarketState f : futures) {
                inMemoryStore.putFuturesState(f);
            }

            Collection<OptionMarketState> options = redisStore.getAllOptionStates();
            for (OptionMarketState o : options) {
                inMemoryStore.putOptionState(o);
            }

            log.info("Recovered MarketStateStore from Redis: underlyings={}, futures={}, options={}",
                    underlyings.size(), futures.size(), options.size());
        } catch (Exception e) {
            log.warn("Could not warm up MarketStateStore from Redis on startup; state will remain unavailable until live/historical rebuild completes.", e);
        }
    }

    /**
     * Primary entry point for processing a live or replayed tick observation into Market State.
     */
    public StateMutationResult processTickObservation(IncomingTickObservation observation) {
        if (observation == null) {
            throw new IllegalArgumentException("observation cannot be null");
        }

        long token = observation.instrumentToken();
        InstrumentResolutionResult resolution = instrumentRegistryService.resolveLiveTickInstrument(token);
        if (!resolution.isResolved()) {
            return new StateMutationResult(
                    token,
                    false,
                    null,
                    null,
                    resolution.diagnosticMessage()
            );
        }

        AnalyticsInstrument instrument = resolution.instrument();
        Object stripeLock = lockForToken(token);

        synchronized (stripeLock) {
            return switch (instrument) {
                case UnderlyingMetadata und -> updateUnderlying(und, observation);
                case OptionContractMetadata opt -> updateOption(opt, observation);
                case FuturesContractMetadata fut -> updateFutures(fut, observation);
            };
        }
    }

    /**
     * Updates state from a finalized 1-minute candle during bootstrap or live candle ingestion.
     * Strictly excludes synthetic candles (isSynthetic == true) from corrupting real market state.
     */
    public StateMutationResult applyClosedCandleObservation(
            UUID eventId,
            long instrumentToken,
            Instant bucketEndTime,
            BigDecimal open,
            BigDecimal high,
            BigDecimal low,
            BigDecimal close,
            long volume,
            Long openInterest,
            boolean isClosed,
            boolean isSynthetic
    ) {
        if (!isClosed || isSynthetic) {
            return new StateMutationResult(
                    instrumentToken,
                    false,
                    null,
                    inMemoryStore.findQuoteByToken(instrumentToken).orElse(null),
                    isSynthetic
                            ? "Excluded synthetic candle from real market state"
                            : "Excluded unclosed candle from real market state"
            );
        }

        IncomingTickObservation syntheticFreeCandleObs = new IncomingTickObservation(
                eventId,
                instrumentToken,
                bucketEndTime,
                Instant.now(),
                close,
                null,
                volume >= 0 ? volume : null,
                null,
                openInterest != null && openInterest >= 0 ? openInterest : null,
                null,
                null,
                null,
                null,
                null,
                null,
                InstrumentQuoteState.SourceTickType.CANDLE_BOOTSTRAP,
                InstrumentQuoteState.MarketTimestampSource.EVENT_TIME
        );

        return processTickObservation(syntheticFreeCandleObs);
    }

    private StateMutationResult updateUnderlying(UnderlyingMetadata metadata, IncomingTickObservation observation) {
        UnderlyingMarketState current = inMemoryStore.findUnderlyingState(metadata.underlyingSymbol()).orElse(null);
        UnderlyingUpdateOutcome outcome = underlyingUpdater.applyTick(metadata, current, observation);

        if (outcome.stateUpdated() && outcome.updatedState() != null) {
            inMemoryStore.putUnderlyingState(outcome.updatedState());
            if (redisMirrorEnabled) {
                redisStore.putUnderlyingState(outcome.updatedState());
            }
        }

        InstrumentQuoteState latestQuote = outcome.updatedState() != null ? outcome.updatedState().quoteState() : null;
        return new StateMutationResult(
                metadata.instrumentToken(),
                outcome.stateUpdated(),
                metadata,
                latestQuote,
                outcome.reason()
        );
    }

    private StateMutationResult updateOption(OptionContractMetadata metadata, IncomingTickObservation observation) {
        OptionMarketState current = inMemoryStore.findOptionStateByToken(metadata.instrumentToken()).orElse(null);
        OptionUpdateOutcome outcome = optionUpdater.applyTick(metadata, current, observation);

        if (outcome.stateUpdated() && outcome.updatedState() != null) {
            inMemoryStore.putOptionState(outcome.updatedState());
            if (redisMirrorEnabled) {
                redisStore.putOptionState(outcome.updatedState());
            }
        }

        InstrumentQuoteState latestQuote = outcome.updatedState() != null ? outcome.updatedState().quoteState() : null;
        return new StateMutationResult(
                metadata.instrumentToken(),
                outcome.stateUpdated(),
                metadata,
                latestQuote,
                outcome.reason()
        );
    }

    private StateMutationResult updateFutures(FuturesContractMetadata metadata, IncomingTickObservation observation) {
        FuturesMarketState current = inMemoryStore.findFuturesStateByToken(metadata.instrumentToken()).orElse(null);
        FuturesUpdateOutcome outcome = futuresUpdater.applyTick(metadata, current, observation);

        if (outcome.stateUpdated() && outcome.updatedState() != null) {
            inMemoryStore.putFuturesState(outcome.updatedState());
            if (redisMirrorEnabled) {
                redisStore.putFuturesState(outcome.updatedState());
            }
        }

        InstrumentQuoteState latestQuote = outcome.updatedState() != null ? outcome.updatedState().quoteState() : null;
        return new StateMutationResult(
                metadata.instrumentToken(),
                outcome.stateUpdated(),
                metadata,
                latestQuote,
                outcome.reason()
        );
    }

    public boolean isUnderlyingStateReady(String underlyingSymbol) {
        return inMemoryStore.findUnderlyingState(underlyingSymbol)
                .map(s -> s.spotPrice() != null && s.spotPrice().compareTo(BigDecimal.ZERO) > 0)
                .orElse(false);
    }

    public Optional<InstrumentQuoteState> getQuoteStateByToken(long instrumentToken) {
        return inMemoryStore.findQuoteByToken(instrumentToken);
    }

    public Optional<InstrumentQuoteState> getQuoteStateByIdentity(InstrumentIdentity identity) {
        return inMemoryStore.findQuoteByIdentity(identity);
    }

    public Optional<UnderlyingMarketState> getUnderlyingState(String underlyingSymbol) {
        return inMemoryStore.findUnderlyingState(underlyingSymbol);
    }

    public Optional<UnderlyingMarketState> getIndiaVixState() {
        return inMemoryStore.findUnderlyingState("INDIA VIX");
    }

    public Optional<OptionMarketState> getOptionStateByToken(long instrumentToken) {
        return inMemoryStore.findOptionStateByToken(instrumentToken);
    }

    public Optional<OptionMarketState> getOptionStateByIdentity(InstrumentIdentity identity) {
        return inMemoryStore.findOptionStateByIdentity(identity);
    }

    public List<OptionMarketState> getOptionChainStates(String underlyingSymbol, LocalDate expiryDate) {
        return inMemoryStore.findOptionStatesByExpiry(underlyingSymbol, expiryDate);
    }

    public Optional<FuturesMarketState> getFuturesStateByToken(long instrumentToken) {
        return inMemoryStore.findFuturesStateByToken(instrumentToken);
    }

    public List<FuturesMarketState> getFuturesStates(String underlyingSymbol) {
        return inMemoryStore.findFuturesStatesByUnderlying(underlyingSymbol);
    }

    public Optional<FuturesMarketState> getFuturesStateByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        return inMemoryStore.findFuturesStateByExpiry(underlyingSymbol, expiryDate);
    }

    /**
     * Assembles a complete point-in-time MarketStateSnapshot for a given underlying (NIFTY or BANKNIFTY).
     */
    public MarketStateSnapshot buildUnderlyingEcosystemSnapshot(String underlyingSymbol) {
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        UnderlyingMarketState spotState = inMemoryStore.findUnderlyingState(normUnderlying).orElse(null);
        UnderlyingMarketState vixState = inMemoryStore.findUnderlyingState("INDIA VIX").orElse(null);
        List<FuturesMarketState> futuresStates = inMemoryStore.findFuturesStatesByUnderlying(normUnderlying);

        List<LocalDate> expiries = instrumentRegistryService.getAvailableOptionExpiries(normUnderlying);
        Map<LocalDate, List<OptionMarketState>> optionsByExpiry = new LinkedHashMap<>();
        for (LocalDate expiry : expiries) {
            List<OptionMarketState> chainStates = inMemoryStore.findOptionStatesByExpiry(normUnderlying, expiry);
            if (!chainStates.isEmpty()) {
                optionsByExpiry.put(expiry, chainStates);
            }
        }

        return new MarketStateSnapshot(
                normUnderlying,
                Instant.now(),
                spotState,
                vixState,
                futuresStates,
                optionsByExpiry
        );
    }

    private Object lockForToken(long instrumentToken) {
        int idx = (int) (Long.hashCode(instrumentToken) & (LOCK_STRIPES - 1));
        return stripedLocks[idx];
    }
}