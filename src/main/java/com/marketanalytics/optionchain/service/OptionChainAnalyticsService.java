package com.marketanalytics.optionchain.service;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.optionchain.builder.OptionChainSnapshotBuilder;
import com.marketanalytics.optionchain.maxpain.MaxPainResult;
import com.marketanalytics.optionchain.model.ExpiryAnalytics;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.openinterest.OiChangeCalculator.ContractHistoricalStatePoint;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import com.marketanalytics.volatility.model.VolatilitySurface;
import com.marketanalytics.volatility.service.VolatilityAnalyticsService;
import com.marketanalytics.volatility.service.VolatilityAnalyticsService.ExpiryVolatilityBundle;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Primary application service facade for Module 8 (Option Chain Analytics Engine).
 * Maintains rolling 15m/30m historical checkpoints per expiry and exposes PCR, OI, and Max Pain analytics.
 */
@Service
public class OptionChainAnalyticsService {

    private static final Duration HORIZON_15_MINUTES = Duration.ofMinutes(15);
    private static final Duration HORIZON_30_MINUTES = Duration.ofMinutes(30);

    private record ChainKey(String underlyingSymbol, LocalDate expiryDate) {}

    private record HistoricalChainCheckpoint(
            Instant marketAsOfTimestamp,
            LocalDate tradingSessionDateIst,
            Map<Long, ContractHistoricalStatePoint> contractPointsByToken,
            BigDecimal callOiWeightedCenterStrike,
            BigDecimal putOiWeightedCenterStrike
    ) {}

    private final MarketSnapshotBuilder snapshotBuilder;
    private final VolatilityAnalyticsService volatilityAnalyticsService;
    private final InstrumentRegistryService instrumentRegistryService;
    private final OptionChainSnapshotBuilder chainSnapshotBuilder;
    private final int maxCheckpointsPerExpiry;

    private final ConcurrentHashMap<ChainKey, OptionChainSnapshot> latestSnapshotsByChain = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ChainKey, NavigableMap<Instant, HistoricalChainCheckpoint>> checkpointHistoryByChain = new ConcurrentHashMap<>();

    public OptionChainAnalyticsService(
            MarketSnapshotBuilder snapshotBuilder,
            VolatilityAnalyticsService volatilityAnalyticsService,
            InstrumentRegistryService instrumentRegistryService,
            OptionChainSnapshotBuilder chainSnapshotBuilder,
            @Value("${analytics.option-chain.max-history-checkpoints:180}") int maxCheckpointsPerExpiry
    ) {
        this.snapshotBuilder = snapshotBuilder;
        this.volatilityAnalyticsService = volatilityAnalyticsService;
        this.instrumentRegistryService = instrumentRegistryService;
        this.chainSnapshotBuilder = chainSnapshotBuilder;
        this.maxCheckpointsPerExpiry = Math.max(30, maxCheckpointsPerExpiry);
    }

    /**
     * Computes a fresh OptionChainSnapshot for the given underlying and expiry date.
     */
    public Optional<OptionChainSnapshot> computeOptionChainSnapshot(
            String underlyingSymbol,
            LocalDate expiryDate,
            Instant valuationTimestamp
    ) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Optional.empty();
        }
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Instant effectiveValuationTime = valuationTimestamp != null ? valuationTimestamp : Instant.now();

        SynchronizationResult syncResult = snapshotBuilder.buildOptionChainSnapshot(
                normUnderlying,
                expiryDate,
                effectiveValuationTime
        );
        if (!syncResult.isUsableForCalculation()) {
            return Optional.empty();
        }

        SynchronizedMarketSnapshot syncedSnapshot = syncResult.snapshot();
        Instant marketAsOf = syncedSnapshot.marketAsOfTimestamp();
        LocalDate sessionDateIst = marketAsOf.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();

        ChainKey chainKey = new ChainKey(normUnderlying, expiryDate);

        // Resolve prior snapshot, 15m-ago checkpoint, and 30m-ago checkpoint from the same IST trading session
        HistoricalChainCheckpoint priorCheckpoint = findCheckpointAtOrBefore(chainKey, marketAsOf.minusSeconds(1), sessionDateIst);
        HistoricalChainCheckpoint checkpoint15m = findCheckpointAtOrBefore(chainKey, marketAsOf.minus(HORIZON_15_MINUTES), sessionDateIst);
        HistoricalChainCheckpoint checkpoint30m = findCheckpointAtOrBefore(chainKey, marketAsOf.minus(HORIZON_30_MINUTES), sessionDateIst);

        // Attach cached or freshly computed VolatilitySurface for ATM/Strike IVs and Deltas
        VolatilitySurface surface = volatilityAnalyticsService
                .getLatestCachedSurfaceAndSkew(normUnderlying, expiryDate)
                .map(ExpiryVolatilityBundle::surface)
                .orElseGet(() -> volatilityAnalyticsService
                        .computeExpirySurfaceAndSkew(normUnderlying, expiryDate, effectiveValuationTime)
                        .map(ExpiryVolatilityBundle::surface)
                        .orElse(null));

        OptionChainSnapshot snapshot = chainSnapshotBuilder.buildSnapshot(
                syncedSnapshot,
                surface,
                priorCheckpoint != null ? priorCheckpoint.contractPointsByToken() : Map.of(),
                checkpoint15m != null ? checkpoint15m.contractPointsByToken() : Map.of(),
                checkpoint30m != null ? checkpoint30m.contractPointsByToken() : Map.of(),
                checkpoint15m != null ? checkpoint15m.callOiWeightedCenterStrike() : null,
                checkpoint15m != null ? checkpoint15m.putOiWeightedCenterStrike() : null
        );

        latestSnapshotsByChain.put(chainKey, snapshot);
        recordCheckpoint(chainKey, snapshot, sessionDateIst);

        return Optional.of(snapshot);
    }

    /**
     * Computes OptionChainSnapshots across all active expiries for a given underlying (e.g., NIFTY or BANKNIFTY).
     */
    public List<OptionChainSnapshot> computeAllActiveExpiryChains(String underlyingSymbol, Instant valuationTimestamp) {
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Instant effectiveNow = valuationTimestamp != null ? valuationTimestamp : Instant.now();
        LocalDate todayIst = effectiveNow.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();

        List<LocalDate> expiries = instrumentRegistryService.getAvailableOptionExpiries(normUnderlying).stream()
                .filter(exp -> !exp.isBefore(todayIst))
                .toList();

        List<OptionChainSnapshot> results = new ArrayList<>(expiries.size());
        for (LocalDate expiry : expiries) {
            computeOptionChainSnapshot(normUnderlying, expiry, effectiveNow).ifPresent(results::add);
        }
        return results;
    }

    public Optional<OptionChainSnapshot> getLatestOptionChainSnapshot(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Optional.empty();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return Optional.ofNullable(latestSnapshotsByChain.get(new ChainKey(norm, expiryDate)));
    }

    public Optional<ExpiryAnalytics> getLatestExpiryAnalytics(String underlyingSymbol, LocalDate expiryDate) {
        return getLatestOptionChainSnapshot(underlyingSymbol, expiryDate)
                .map(OptionChainSnapshot::expiryAnalytics);
    }

    public Optional<MaxPainResult> getLatestMaxPain(String underlyingSymbol, LocalDate expiryDate) {
        return getLatestExpiryAnalytics(underlyingSymbol, expiryDate)
                .map(ExpiryAnalytics::maxPainResult);
    }

    private void recordCheckpoint(ChainKey chainKey, OptionChainSnapshot snapshot, LocalDate sessionDateIst) {
        Map<Long, ContractHistoricalStatePoint> pointsByToken = new HashMap<>(snapshot.strikes().size() * 2);

        for (StrikeAnalytics sa : snapshot.strikes()) {
            var call = sa.callLeg();
            if (call != null && call.instrumentToken() != null && call.liveQuotePresent()) {
                pointsByToken.put(call.instrumentToken(), new ContractHistoricalStatePoint(
                        call.instrumentToken(),
                        call.lastPrice(),
                        call.openInterest(),
                        call.cumulativeVolume()
                ));
            }
            var put = sa.putLeg();
            if (put != null && put.instrumentToken() != null && put.liveQuotePresent()) {
                pointsByToken.put(put.instrumentToken(), new ContractHistoricalStatePoint(
                        put.instrumentToken(),
                        put.lastPrice(),
                        put.openInterest(),
                        put.cumulativeVolume()
                ));
            }
        }

        var oiAnalytics = snapshot.expiryAnalytics().openInterestAnalytics();
        HistoricalChainCheckpoint checkpoint = new HistoricalChainCheckpoint(
                snapshot.marketAsOfTimestamp(),
                sessionDateIst,
                Map.copyOf(pointsByToken),
                oiAnalytics.callOiWeightedCenterStrike(),
                oiAnalytics.putOiWeightedCenterStrike()
        );

        NavigableMap<Instant, HistoricalChainCheckpoint> timeline = checkpointHistoryByChain.computeIfAbsent(
                chainKey, k -> Collections.synchronizedNavigableMap(new TreeMap<>())
        );

        synchronized (timeline) {
            // Evict any stale checkpoints from prior trading sessions on session boundary rollover
            timeline.entrySet().removeIf(e -> !e.getValue().tradingSessionDateIst().equals(sessionDateIst));
            timeline.put(snapshot.marketAsOfTimestamp(), checkpoint);
            while (timeline.size() > maxCheckpointsPerExpiry) {
                timeline.pollFirstEntry();
            }
        }
    }

    private HistoricalChainCheckpoint findCheckpointAtOrBefore(
            ChainKey chainKey,
            Instant targetTime,
            LocalDate requiredSessionDateIst
    ) {
        NavigableMap<Instant, HistoricalChainCheckpoint> timeline = checkpointHistoryByChain.get(chainKey);
        if (timeline == null || timeline.isEmpty()) {
            return null;
        }
        synchronized (timeline) {
            Map.Entry<Instant, HistoricalChainCheckpoint> floor = timeline.floorEntry(targetTime);
            if (floor != null && floor.getValue().tradingSessionDateIst().equals(requiredSessionDateIst)) {
                return floor.getValue();
            }
            return null;
        }
    }
}