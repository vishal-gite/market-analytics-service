package com.marketanalytics.analytics.trigger;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.AnalyticsInstrument.InstrumentCategory;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerWorkRepository.WorkItem;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.publishing.service.OptionAnalyticsProcessingService;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;
import com.marketanalytics.observability.tracing.TraceHeaderSupport;

@Component
@EnableConfigurationProperties(AnalyticsTriggerProperties.class)
public class AnalyticsTriggerCoordinator {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsTriggerCoordinator.class);
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");
    private static final int MAX_RETAINED_THROTTLE_KEYS = 8192;
    private static final long REJECTION_LOG_INTERVAL_MS = 60_000L;
    private static final int MAX_REJECTION_LOG_KEYS = 4096;

    public enum TickCategory {
        UNDERLYING_INDEX,
        OPTION_CONTRACT,
        FUTURES_CONTRACT,
        OTHER_INSTRUMENT,
        UNKNOWN_INSTRUMENT
    }

    public enum TriggerReason {
        UNDERLYING_TICK,
        OPTION_TICK,
        FUTURES_TICK,
        RETRY,
        RECOVERY
    }

    private record ContractKey(long token, UUID masterVersionId, String derivativeKey, String underlyingSymbol) {}

    private record TriggerCommand(
            InstrumentIdentity identity,
            TriggerReason reason,
            UUID sourceEventId,
            Instant sourceMarketTimestamp,
            int retryAttempt,
            String traceId,
            String traceparent,
            String tracestate
    ) {
        TriggerCommand retry() {
            return new TriggerCommand(identity, TriggerReason.RETRY, sourceEventId,
                    sourceMarketTimestamp, retryAttempt + 1, traceId, traceparent, tracestate);
        }
    }

    private final class PendingCalculation implements Runnable {
        private final ContractKey key;
        private TriggerCommand latest;
        private TriggerCommand running;

        private PendingCalculation(ContractKey key, TriggerCommand initial) {
            this.key = key;
            this.latest = initial;
        }

        @Override
        public void run() {
            try {
                runPendingCalculation(this);
            } finally {
                resubmitStrandedWork(this);
            }
        }
    }

    private final AnalyticsTriggerProperties properties;
    private final InstrumentRegistryService instrumentRegistryService;
    private final MarketStateService marketStateService;
    private final OptionAnalyticsProcessingService processingService;
    private final OptionPricingService pricingService;
    private final StaleObservationPolicy freshnessPolicy;
    private final AnalyticsTriggerWorkRepository workRepository;
    private final MeterRegistry meterRegistry;
    private final ThreadPoolExecutor executor;
    private volatile long derivativeUnderlyingCount;
    private volatile int maxPendingPerUnderlying;
    private final Object schedulerLock = new Object();
    private final Map<ContractKey, PendingCalculation> pending = new HashMap<>();
    private final Map<String, Integer> pendingByUnderlying = new HashMap<>();
    private final LinkedHashMap<ContractKey, Long> lastStartedAt = new LinkedHashMap<>(128, 0.75f, true);
    private final Map<Long, Long> lastRejectionLogAt = new HashMap<>();
    private NumericTraceIdAllocator traceIdAllocator;

    public AnalyticsTriggerCoordinator(
            AnalyticsTriggerProperties properties,
            InstrumentRegistryService instrumentRegistryService,
            MarketStateService marketStateService,
            OptionAnalyticsProcessingService processingService,
            OptionPricingService pricingService,
            StaleObservationPolicy freshnessPolicy,
            AnalyticsTriggerWorkRepository workRepository,
            MeterRegistry meterRegistry
    ) {
        this.properties = properties;
        this.instrumentRegistryService = instrumentRegistryService;
        this.marketStateService = marketStateService;
        this.processingService = processingService;
        this.pricingService = pricingService;
        this.freshnessPolicy = freshnessPolicy;
        this.workRepository = workRepository;
        this.meterRegistry = meterRegistry;
        this.maxPendingPerUnderlying = properties.queueCapacity();
        refreshFairShareLimitIfRegistryLoaded();
        ThreadFactory threadFactory = task -> {
            Thread thread = new Thread(task, "analytics-trigger-worker");
            thread.setDaemon(false);
            return thread;
        };
        this.executor = new ThreadPoolExecutor(
                properties.workerConcurrency(),
                properties.workerConcurrency(),
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(properties.queueCapacity(), true),
                threadFactory,
                new ThreadPoolExecutor.AbortPolicy()
        );
        meterRegistry.gauge("analytics.trigger.queue.depth", executor, pool -> pool.getQueue().size());
        meterRegistry.gauge("analytics.trigger.active.calculations", executor, ThreadPoolExecutor::getActiveCount);
    }

    @Autowired
    void setTraceIdAllocator(NumericTraceIdAllocator allocator) {
        this.traceIdAllocator = allocator;
    }

    private String resolveTraceId(String candidate) {
        if (TraceHeaderSupport.validTraceId(candidate)) {
            return candidate;
        }
        return traceIdAllocator != null ? traceIdAllocator.nextId() : "0000000000";
    }

    public TickCategory classify(AnalyticsInstrument instrument) {
        if (instrument == null) {
            return TickCategory.UNKNOWN_INSTRUMENT;
        }
        return switch (instrument) {
            case UnderlyingMetadata underlying when underlying.category() == InstrumentCategory.INDEX_UNDERLYING ->
                    TickCategory.UNDERLYING_INDEX;
            case OptionContractMetadata ignored -> TickCategory.OPTION_CONTRACT;
            case FuturesContractMetadata ignored -> TickCategory.FUTURES_CONTRACT;
            default -> TickCategory.OTHER_INSTRUMENT;
        };
    }

    /**
     * Called only after a normalized event has been resolved and applied to MarketStateService.
     * Queue admission is bounded; a full queue is surfaced to the consumer so its offset is not committed.
     */
    public void onMarketStateUpdated(AnalyticsInstrument instrument, IncomingTickObservation observation) {
        refreshFairShareLimitIfRegistryLoaded();
        if (!properties.enabled()) {
            increment("skipped", "disabled");
            return;
        }
        if (instrument == null || observation == null || !instrument.isActive()) {
            increment("skipped", "unresolved_or_inactive");
            return;
        }

        switch (classify(instrument)) {
            case UNDERLYING_INDEX -> {
                if (!properties.underlyingTickEnabled()) {
                    increment("skipped", "underlying_trigger_disabled");
                    return;
                }
                UnderlyingMetadata underlying = (UnderlyingMetadata) instrument;
                if (!underlying.hasTradableDerivatives()) {
                    increment("skipped", "underlying_has_no_derivatives");
                    return;
                }
                List<OptionContractMetadata> contracts = selectUnderlyingContracts(
                        underlying.underlyingSymbol(),
                        null
                );
                submitContracts(contracts, TriggerReason.UNDERLYING_TICK, observation);
            }
            case OPTION_CONTRACT -> {
                if (!properties.optionTickEnabled()) {
                    increment("skipped", "option_trigger_disabled");
                    return;
                }
                OptionContractMetadata option = (OptionContractMetadata) instrument;
                if (isEligible(option)) {
                    submitContracts(List.of(option), TriggerReason.OPTION_TICK, observation);
                } else {
                    increment("skipped", "inactive_or_expired_option");
                }
            }
            case FUTURES_CONTRACT -> {
                if (!properties.futuresTickEnabled()) {
                    increment("skipped", "futures_trigger_disabled");
                    return;
                }
                FuturesContractMetadata futures = (FuturesContractMetadata) instrument;
                if (pricingService.getConfiguredModelType() != PricingModelType.BLACK_76) {
                    increment("skipped", "futures_not_a_pricing_dependency");
                    return;
                }
                if (!futures.isActive() || futures.expiryDate().isBefore(marketDate())) {
                    increment("skipped", "inactive_or_expired_future");
                    return;
                }
                List<OptionContractMetadata> contracts = selectUnderlyingContracts(
                        futures.underlyingSymbol(),
                        futures.expiryDate()
                );
                submitContracts(contracts, TriggerReason.FUTURES_TICK, observation);
            }
            case OTHER_INSTRUMENT -> {
                increment("skipped", "other_instrument");
                log.debug("Skipping option analytics trigger for non-option instrument [token={}, category={}]",
                        instrument.instrumentToken(), instrument.category());
            }
            case UNKNOWN_INSTRUMENT -> {
                increment("skipped", "unknown_instrument");
                log.warn("Skipping option analytics trigger for unknown instrument [token={}]", observation.instrumentToken());
            }
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void recoverFromRecoveredMarketState() {
        refreshFairShareLimitIfRegistryLoaded();
        if (!properties.enabled() || !properties.startupRecoveryEnabled()) {
            return;
        }
        int recoveredContracts = 0;
        for (AnalyticsInstrument instrument : instrumentRegistryService.getAllActiveInstruments()) {
            if (!(instrument instanceof UnderlyingMetadata underlying)
                    || underlying.category() != InstrumentCategory.INDEX_UNDERLYING
                    || !underlying.isActive()
                    || !underlying.hasTradableDerivatives()) {
                continue;
            }
            UnderlyingMarketState state = marketStateService.getUnderlyingState(underlying.underlyingSymbol()).orElse(null);
            if (state == null || !isFreshPositiveSpot(state, Instant.now())) {
                continue;
            }
            List<OptionContractMetadata> contracts = selectUnderlyingContracts(underlying.underlyingSymbol(), null);
            for (OptionContractMetadata contract : contracts) {
                OptionMarketState optionState = findFreshOptionState(contract, Instant.now());
                if (optionState == null) {
                    continue;
                }
                UUID sourceEventId = optionState.quoteState().lastProcessedEventId();
                IncomingTickObservation recovery = new IncomingTickObservation(
                        sourceEventId,
                        contract.instrumentToken(),
                        optionState.quoteState().exchangeTimestamp(),
                        optionState.quoteState().ingressTimestamp(),
                        optionState.lastPrice(),
                        null,
                        optionState.cumulativeVolume(),
                        null,
                        optionState.openInterest(),
                        null,
                        null,
                        null,
                        null,
                        optionState.quoteState().bidLevels(),
                        optionState.quoteState().askLevels(),
                        optionState.quoteState().sourceTickType(),
                        optionState.quoteState().timestampSource()
                );
                try {
                    enqueue(contract, TriggerReason.RECOVERY, recovery);
                } catch (IllegalStateException e) {
                    log.error("Startup analytics recovery stopped because the bounded queue is full; later underlying/futures ticks or a subsequent restart may reschedule remaining contracts",
                            e);
                    return;
                }
                recoveredContracts++;
            }
        }
        if (recoveredContracts > 0) {
            log.info("Queued {} eligible option calculations from recovered market state", recoveredContracts);
        }
    }

    @Scheduled(fixedDelayString = "${analytics.trigger.recovery-poll-interval-ms:5000}")
    public void recoverDurableWork() {
        if (!properties.enabled()) {
            return;
        }
        try {
            for (WorkItem item : workRepository.findAvailable(properties.queueCapacity())) {
                try {
                    recoverWorkItem(item);
                } catch (RuntimeException e) {
                    log.error("Failed admitting durable analytics trigger work [token={}, derivativeKey={}]",
                            item.instrumentToken(), item.derivativeKey(), e);
                }
            }
        } catch (RuntimeException e) {
            log.error("Failed loading durable analytics trigger work; pending rows remain available for retry", e);
        }
    }

    private void recoverWorkItem(WorkItem item) {
        InstrumentResolutionResult resolution =
                instrumentRegistryService.resolveLiveTickInstrument(item.instrumentToken());
        if (!(resolution.instrument() instanceof OptionContractMetadata contract)
                || !isEligible(contract)
                || !contract.masterVersionId().equals(item.masterVersionId())
                || !contract.identity().canonicalDerivativeKey().equals(item.derivativeKey())
                || !contract.underlyingSymbol().equalsIgnoreCase(item.underlyingSymbol())) {
            workRepository.markObsoleteIfCurrent(item,
                    "Instrument is inactive or its master identity no longer matches the durable trigger");
            increment("durable.obsolete", "instrument_identity_changed");
            return;
        }
        if (findFreshOptionState(contract, Instant.now()) == null) {
            workRepository.markObsoleteIfCurrent(item,
                    "No matching fresh option quote is available; a subsequent option tick will trigger calculation");
            increment("durable.obsolete", "option_quote_unavailable");
            return;
        }
        TriggerCommand command = new TriggerCommand(
                contract.identity(),
                item.reason(),
                item.sourceEventId(),
                item.sourceMarketTimestamp(),
                item.retryAttempt(),
                resolveTraceId(item.traceId()),
                item.traceparent(),
                item.tracestate()
        );
        submitPending(contract, command);
    }

    public int queueDepth() {
        return executor.getQueue().size();
    }

    public int activeCalculations() {
        return executor.getActiveCount();
    }

    public int pendingContractCount() {
        synchronized (schedulerLock) {
            return pending.size();
        }
    }

    private List<OptionContractMetadata> selectUnderlyingContracts(String underlyingSymbol, LocalDate exactExpiry) {
        Instant now = Instant.now();
        UnderlyingMarketState underlying = marketStateService.getUnderlyingState(underlyingSymbol).orElse(null);
        if (underlying == null || !isFreshPositiveSpot(underlying, now)) {
            increment("skipped", "underlying_dependency_unavailable");
            return List.of();
        }

        List<LocalDate> expiries = exactExpiry != null
                ? List.of(exactExpiry)
                : instrumentRegistryService.getAvailableOptionExpiries(underlyingSymbol).stream()
                    .filter(expiry -> !expiry.isBefore(marketDate()))
                    .sorted()
                    .limit(properties.expiryCount() == 0 ? Long.MAX_VALUE : properties.expiryCount())
                    .toList();
        if (expiries.isEmpty()) {
            increment("skipped", "no_eligible_expiry");
            return List.of();
        }

        Set<LocalDate> selectedExpiries = new LinkedHashSet<>(expiries);
        List<OptionContractMetadata> candidates = new ArrayList<>();
        for (LocalDate expiry : selectedExpiries) {
            if (expiry.isBefore(marketDate())) {
                continue;
            }
            List<OptionContractMetadata> chain = instrumentRegistryService.getOptionChainContracts(underlyingSymbol, expiry);
            Set<BigDecimal> selectedStrikes = selectStrikes(chain, underlying.spotPrice());
            chain.stream()
                    .filter(this::isEligible)
                    .filter(contract -> contract.underlyingSymbol().equalsIgnoreCase(underlyingSymbol))
                    .filter(contract -> contract.expiryDate().equals(expiry))
                    .filter(contract -> selectedStrikes.contains(contract.strikePrice()))
                    .filter(contract -> findFreshOptionState(contract, now) != null)
                    .forEach(candidates::add);
        }

        candidates.sort(Comparator
                .comparing(OptionContractMetadata::expiryDate)
                .thenComparing(contract -> contract.strikePrice().subtract(underlying.spotPrice()).abs())
                .thenComparing(OptionContractMetadata::optionType)
                .thenComparingLong(OptionContractMetadata::instrumentToken));

        if (candidates.size() > properties.maxContractsPerUnderlying()) {
            incrementBy("contracts.truncated", "selection_limit", candidates.size() - properties.maxContractsPerUnderlying());
            log.warn("Option trigger selection capped by configured maximum [underlying={}, selected={}, eligible={}, max={}]",
                    underlyingSymbol, properties.maxContractsPerUnderlying(), candidates.size(),
                    properties.maxContractsPerUnderlying());
            candidates = new ArrayList<>(candidates.subList(0, properties.maxContractsPerUnderlying()));
        }
        incrementBy("contracts.selected", "market_tick", candidates.size());
        return List.copyOf(candidates);
    }

    private Set<BigDecimal> selectStrikes(List<OptionContractMetadata> chain, BigDecimal spot) {
        Set<BigDecimal> listed = new LinkedHashSet<>();
        chain.stream().filter(this::isEligible).map(OptionContractMetadata::strikePrice).forEach(listed::add);
        if (properties.strikeCountEachSide() == 0 || listed.isEmpty()) {
            return listed;
        }

        List<BigDecimal> below = listed.stream()
                .filter(strike -> strike.compareTo(spot) < 0)
                .sorted(Comparator.reverseOrder())
                .limit(properties.strikeCountEachSide())
                .toList();
        List<BigDecimal> above = listed.stream()
                .filter(strike -> strike.compareTo(spot) >= 0)
                .sorted()
                .limit(properties.strikeCountEachSide() + 1L)
                .toList();
        Set<BigDecimal> selected = new LinkedHashSet<>(below);
        selected.addAll(above);
        return selected;
    }

    private boolean isEligible(OptionContractMetadata contract) {
        return contract != null
                && contract.isActive()
                && contract.instrumentToken() > 0
                && contract.expiryDate() != null
                && !contract.expiryDate().isBefore(marketDate())
                && contract.strikePrice() != null
                && contract.strikePrice().signum() > 0
                && contract.optionType() != null
                && contract.identity() != null
                && contract.identity().masterVersionId().equals(contract.masterVersionId())
                && contract.identity().canonicalDerivativeKey() != null;
    }

    private boolean isFreshPositiveSpot(UnderlyingMarketState state, Instant now) {
        InstrumentQuoteState quote = state.quoteState();
        return state.spotPrice() != null
                && state.spotPrice().signum() > 0
                && quote != null
                && quote.isFreshAt(now, freshnessPolicy.getMaxUnderlyingSpotAge());
    }

    private OptionMarketState findFreshOptionState(OptionContractMetadata contract, Instant now) {
        OptionMarketState state = marketStateService.getOptionStateByToken(contract.instrumentToken()).orElse(null);
        if (state == null
                || !state.identity().equals(contract.identity())
                || !state.isFreshAt(now, freshnessPolicy.getMaxOptionQuoteAge())) {
            increment("skipped", "option_quote_unavailable");
            return null;
        }
        return state;
    }

    private void submitContracts(
            List<OptionContractMetadata> contracts,
            TriggerReason reason,
            IncomingTickObservation observation
    ) {
        for (OptionContractMetadata contract : contracts) {
            enqueue(contract, reason, observation);
        }
    }

    private void enqueue(
            OptionContractMetadata contract,
            TriggerReason reason,
            IncomingTickObservation observation
    ) {
        if (!isEligible(contract)) {
            increment("skipped", "invalid_contract_metadata");
            return;
        }
        String traceId = resolveTraceId(MDC.get("traceId"));
        TriggerCommand command = new TriggerCommand(
                contract.identity(),
                reason,
                observation.eventId(),
                observation.effectiveEventTimestamp(),
                0,
                traceId,
                MDC.get("traceparent"),
                MDC.get("tracestate")
        );
        workRepository.enqueue(
                contract.instrumentToken(),
                contract.masterVersionId(),
                contract.identity().canonicalDerivativeKey(),
                contract.underlyingSymbol(),
                observation.eventId(),
                observation.effectiveEventTimestamp(),
                reason,
                traceId,
                command.traceparent(),
                command.tracestate()
        );
        submitPending(contract, command);
    }

    private void submitPending(OptionContractMetadata contract, TriggerCommand command) {
        ContractKey key = new ContractKey(
                contract.instrumentToken(),
                contract.masterVersionId(),
                contract.identity().canonicalDerivativeKey(),
                contract.underlyingSymbol()
        );
        synchronized (schedulerLock) {
            PendingCalculation current = pending.get(key);
            if (current != null) {
                TriggerCommand newest = current.latest != null ? current.latest : current.running;
                if (newest == null
                        || (!command.sourceEventId().equals(newest.sourceEventId())
                        && command.sourceMarketTimestamp().compareTo(newest.sourceMarketTimestamp()) >= 0)) {
                    current.latest = command;
                }
                increment("deduplicated", command.reason().name());
                return;
            }
            int underlyingPending = pendingByUnderlying.getOrDefault(key.underlyingSymbol(), 0);
            if (underlyingPending >= maxPendingPerUnderlying) {
                increment("queue.fairness_deferred", key.underlyingSymbol());
                throw new IllegalStateException(
                        "Automatic analytics per-underlying queue share is full; normalized tick will be retried"
                );
            }

            PendingCalculation task = new PendingCalculation(key, command);
            pending.put(key, task);
            pendingByUnderlying.merge(key.underlyingSymbol(), 1, Integer::sum);
            try {
                executor.execute(task);
            } catch (RejectedExecutionException e) {
                removePending(task);
                increment("queue.saturated", command.reason().name());
                throw new IllegalStateException(
                        "Automatic analytics queue is full; normalized tick will be retried",
                        e
                );
            }
        }
        increment("accepted", command.reason().name());
    }

    private void runPendingCalculation(PendingCalculation task) {
        while (!Thread.currentThread().isInterrupted()) {
            TriggerCommand command;
            long throttleDelay;
            synchronized (schedulerLock) {
                if (Thread.currentThread().isInterrupted()) {
                    removePending(task);
                    return;
                }
                command = task.latest;
                if (command == null) {
                    removePending(task);
                    return;
                }
                long previousStart = lastStartedAt.getOrDefault(task.key, 0L);
                throttleDelay = Math.max(0L,
                        properties.minimumTriggerIntervalMs() - (System.currentTimeMillis() - previousStart));
            }
            if (throttleDelay > 0L) {
                sleep(throttleDelay);
                continue;
            }

            synchronized (schedulerLock) {
                command = task.latest;
                if (command == null) {
                    continue;
                }
                task.latest = null;
                task.running = command;
                lastStartedAt.put(task.key, System.currentTimeMillis());
                trimThrottleHistory();
            }

            TraceHeaderSupport.Context trace = TraceHeaderSupport.child(
                    resolveTraceId(command.traceId()), command.traceparent(), command.tracestate());
            MDC.put("traceId", trace.traceId());
            MDC.put("spanId", trace.spanId());
            MDC.put("traceparent", trace.traceparent());
            if (trace.parentSpanId() != null) {
                MDC.put("parentSpanId", trace.parentSpanId());
            } else {
                MDC.remove("parentSpanId");
            }
            if (trace.tracestate() != null) {
                MDC.put("tracestate", trace.tracestate());
            } else {
                MDC.remove("tracestate");
            }
            try {
                InstrumentResolutionResult resolution =
                        instrumentRegistryService.resolveLiveTickInstrument(task.key.token());
                if (!(resolution.instrument() instanceof OptionContractMetadata activeOption)
                        || !activeOption.identity().equals(command.identity())
                        || !activeOption.isActive()) {
                    workRepository.markObsoleteIfCurrent(workItem(task.key, command),
                            "Queued option contract is no longer active in the instrument master");
                    increment("skipped", "instrument_version_changed");
                    log.warn("Discarding queued option calculation for stale instrument identity [token={}, derivativeKey={}, reason={}]",
                            task.key.token(), command.identity().canonicalDerivativeKey(), command.reason());
                    synchronized (schedulerLock) {
                        task.running = null;
                    }
                    continue;
                }
                if (findFreshOptionState(activeOption, Instant.now()) == null) {
                    workRepository.markObsoleteIfCurrent(workItem(task.key, command),
                            "No matching fresh option quote is available; a subsequent option tick will trigger calculation");
                    synchronized (schedulerLock) {
                        task.running = null;
                    }
                    continue;
                }

                Timer.Sample sample = Timer.start(meterRegistry);
                var result = processingService.processOption(activeOption.instrumentToken(), null);
                sample.stop(meterRegistry.timer("analytics.calculation.duration", "model",
                        pricingService.getConfiguredModelType().name()));
                if (result.available() && result.pricingPublished()) {
                    workRepository.markCompletedIfCurrent(workItem(task.key, command));
                    increment("calculation.success", command.reason().name());
                } else {
                    String diagnostic = result.diagnosticMessage();
                    workRepository.deferIfCurrent(
                            workItem(task.key, command),
                            retryDelay(command.retryAttempt()),
                            diagnostic == null ? "Analytics calculation was unavailable or rejected" : diagnostic
                    );
                    increment("calculation.rejected", command.reason().name());
                    if (shouldLogRejection(task.key.token())) {
                        log.info("Automatic option calculation was unavailable or rejected [token={}, derivativeKey={}, trigger={}, sourceEventId={}, marketTimestamp={}, diagnostic={}]",
                                task.key.token(), command.identity().canonicalDerivativeKey(), command.reason(),
                                command.sourceEventId(), command.sourceMarketTimestamp(), diagnostic);
                    } else {
                        increment("rejection_log_suppressed", command.reason().name());
                    }
                }
            } catch (RuntimeException e) {
                increment("calculation.failure", command.reason().name());
                log.error("Automatic option calculation failed [token={}, derivativeKey={}, trigger={}, sourceEventId={}, marketTimestamp={}, retryAttempt={}]: {}",
                        task.key.token(), command.identity().canonicalDerivativeKey(), command.reason(),
                        command.sourceEventId(), command.sourceMarketTimestamp(), command.retryAttempt(),
                        e.getMessage(), e);
                if (properties.maxRetries() > command.retryAttempt()) {
                    synchronized (schedulerLock) {
                        if (task.latest == null) {
                            task.latest = command.retry();
                        }
                    }
                    sleep(properties.retryDelayMs());
                } else {
                    workRepository.deferIfCurrent(
                            workItem(task.key, command),
                            retryDelay(command.retryAttempt()),
                            e.toString()
                    );
                }
            } finally {
                MDC.remove("traceId");
                MDC.remove("spanId");
                MDC.remove("traceparent");
                MDC.remove("tracestate");
                MDC.remove("parentSpanId");
            }
            synchronized (schedulerLock) {
                task.running = null;
            }
        }
        synchronized (schedulerLock) {
            removePending(task);
        }
    }

    private WorkItem workItem(ContractKey key, TriggerCommand command) {
        return new WorkItem(
                key.token(),
                key.masterVersionId(),
                key.derivativeKey(),
                key.underlyingSymbol(),
                command.sourceEventId(),
                command.sourceMarketTimestamp(),
                command.reason(),
                command.retryAttempt(),
                command.traceId(),
                command.traceparent(),
                command.tracestate()
        );
    }

    private Duration retryDelay(int attempt) {
        long base = Math.min(300_000L, properties.retryDelayMs());
        long multiplier = 1L << Math.min(Math.max(0, attempt), 10);
        long delayMillis = base > 0 && multiplier > 300_000L / base
                ? 300_000L
                : base * multiplier;
        return Duration.ofMillis(delayMillis);
    }

    private void trimThrottleHistory() {
        while (lastStartedAt.size() > MAX_RETAINED_THROTTLE_KEYS) {
            ContractKey eldest = lastStartedAt.keySet().iterator().next();
            lastStartedAt.remove(eldest);
        }
    }

    private void resubmitStrandedWork(PendingCalculation task) {
        synchronized (schedulerLock) {
            if (pending.get(task.key) != task) {
                return;
            }
            if (task.latest == null) {
                removePending(task);
                return;
            }
            if (executor.isShutdown()) {
                return;
            }
            try {
                executor.execute(task);
            } catch (RejectedExecutionException e) {
                log.error("Could not resubmit stranded option calculation [token={}, derivativeKey={}]; a later market tick or startup recovery is required",
                        task.key.token(), task.key.derivativeKey(), e);
            }
        }
    }

    private void removePending(PendingCalculation task) {
        if (pending.remove(task.key, task)) {
            pendingByUnderlying.computeIfPresent(task.key.underlyingSymbol(), (underlying, count) ->
                    count <= 1 ? null : count - 1);
        }
    }

    private void refreshFairShareLimitIfRegistryLoaded() {
        if (derivativeUnderlyingCount > 0) {
            return;
        }
        var activeInstruments = instrumentRegistryService.getAllActiveInstruments();
        if (activeInstruments == null || activeInstruments.isEmpty()) {
            return;
        }
        long count = activeInstruments.stream()
                .filter(UnderlyingMetadata.class::isInstance)
                .map(UnderlyingMetadata.class::cast)
                .filter(underlying -> underlying.category() == InstrumentCategory.INDEX_UNDERLYING
                        && underlying.hasTradableDerivatives()
                        && underlying.isActive())
                .map(UnderlyingMetadata::underlyingSymbol)
                .distinct()
                .count();
        if (count > 0) {
            derivativeUnderlyingCount = count;
            maxPendingPerUnderlying = Math.max(
                    1,
                    properties.queueCapacity() / (int) count
            );
            log.info("Configured per-underlying analytics queue share [underlyings={}, maxPendingPerUnderlying={}]",
                    count, maxPendingPerUnderlying);
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private LocalDate marketDate() {
        return LocalDate.now(MARKET_ZONE);
    }

    private void increment(String metric, String reason) {
        Counter.builder("analytics.trigger." + metric)
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    private void incrementBy(String metric, String reason, double amount) {
        Counter.builder("analytics.trigger." + metric)
                .tag("reason", reason)
                .register(meterRegistry)
                .increment(amount);
    }

    private boolean shouldLogRejection(long instrumentToken) {
        long now = System.currentTimeMillis();
        synchronized (lastRejectionLogAt) {
            Long lastLoggedAt = lastRejectionLogAt.get(instrumentToken);
            if (lastLoggedAt != null && now - lastLoggedAt < REJECTION_LOG_INTERVAL_MS) {
                return false;
            }
            lastRejectionLogAt.put(instrumentToken, now);
            if (lastRejectionLogAt.size() > MAX_REJECTION_LOG_KEYS) {
                lastRejectionLogAt.entrySet().removeIf(entry ->
                        now - entry.getValue() >= REJECTION_LOG_INTERVAL_MS);
                while (lastRejectionLogAt.size() > MAX_REJECTION_LOG_KEYS) {
                    lastRejectionLogAt.remove(lastRejectionLogAt.keySet().iterator().next());
                }
            }
            return true;
        }
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(properties.shutdownTimeoutMs(), TimeUnit.MILLISECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
