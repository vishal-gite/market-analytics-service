package com.marketanalytics.synchronization.service;

import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.synchronization.aligner.OptionChainAligner;
import com.marketanalytics.synchronization.aligner.SpotFuturesAligner;
import com.marketanalytics.synchronization.aligner.UnderlyingOptionAligner;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.CalculationTargetType;
import com.marketanalytics.synchronization.ordering.EventTimeOrderingService;
import com.marketanalytics.synchronization.ordering.EventTimeOrderingService.OrderingEvaluation;
import com.marketanalytics.synchronization.ordering.LateEventHandler;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventDecision;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Primary service orchestrator for Module 4 (Synchronization Engine).
 * Builds time-aligned, freshness-validated market snapshots for Pricing, Greeks, Futures, Option Chain, and Surface engines.
 */
@Service
public class MarketSnapshotBuilder {

    private final MarketStateService marketStateService;
    private final InstrumentRegistryService instrumentRegistryService;
    private final UnderlyingOptionAligner underlyingOptionAligner;
    private final SpotFuturesAligner spotFuturesAligner;
    private final OptionChainAligner optionChainAligner;
    private final EventTimeOrderingService eventTimeOrderingService;
    private final LateEventHandler lateEventHandler;
    private final StaleObservationPolicy policy;

    public MarketSnapshotBuilder(
            MarketStateService marketStateService,
            InstrumentRegistryService instrumentRegistryService,
            UnderlyingOptionAligner underlyingOptionAligner,
            SpotFuturesAligner spotFuturesAligner,
            OptionChainAligner optionChainAligner,
            EventTimeOrderingService eventTimeOrderingService,
            LateEventHandler lateEventHandler,
            StaleObservationPolicy policy
    ) {
        this.marketStateService = marketStateService;
        this.instrumentRegistryService = instrumentRegistryService;
        this.underlyingOptionAligner = underlyingOptionAligner;
        this.spotFuturesAligner = spotFuturesAligner;
        this.optionChainAligner = optionChainAligner;
        this.eventTimeOrderingService = eventTimeOrderingService;
        this.lateEventHandler = lateEventHandler;
        this.policy = policy;
    }

    /**
     * Evaluates event-time ordering and late-arrival disposition before triggering downstream calculations.
     */
    public LateEventDecision evaluateEventOrdering(
            long instrumentToken,
            String underlyingSymbol,
            Instant eventTimestamp,
            Instant referenceSystemTime
    ) {
        OrderingEvaluation eval = eventTimeOrderingService.evaluateAndAdvanceTokenWatermark(
                instrumentToken, underlyingSymbol, eventTimestamp, referenceSystemTime
        );
        return lateEventHandler.evaluate(eval);
    }

    /**
     * Builds a synchronized snapshot for a single Option contract (for IV and Greeks calculation).
     */
    public SynchronizationResult buildOptionPricingSnapshot(long optionInstrumentToken, Instant valuationTimestamp) {
        Optional<OptionMarketState> optionStateOpt = marketStateService.getOptionStateByToken(optionInstrumentToken);
        if (optionStateOpt.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    Set.of(),
                    Duration.ZERO,
                    policy.getMaxSpotOptionSkew(),
                    "No OptionMarketState found for token=" + optionInstrumentToken
            );
        }

        OptionMarketState optionState = optionStateOpt.get();
        String underlyingSymbol = optionState.underlyingSymbol();

        Optional<UnderlyingMarketState> spotStateOpt = marketStateService.getUnderlyingState(underlyingSymbol);
        if (spotStateOpt.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    Set.of(),
                    Duration.ZERO,
                    policy.getMaxSpotOptionSkew(),
                    "No UnderlyingMarketState found for underlying=" + underlyingSymbol
            );
        }

        // A futures reference is valid only for the option's exact expiry.
        FuturesMarketState matchingFutures = marketStateService
                .getFuturesStateByExpiry(underlyingSymbol, optionState.expiryDate())
                .orElse(null);

        UnderlyingMarketState vixState = marketStateService.getIndiaVixState().orElse(null);

        return underlyingOptionAligner.alignForPricingAndGreeks(
                spotStateOpt.get(),
                optionState,
                matchingFutures,
                vixState,
                valuationTimestamp
        );
    }

    /**
     * Builds a synchronized snapshot for a Futures contract and its underlying Spot index (for Basis and Implied Carry).
     */
    public SynchronizationResult buildSpotFuturesSnapshot(long futuresInstrumentToken, Instant valuationTimestamp) {
        Optional<FuturesMarketState> futuresStateOpt = marketStateService.getFuturesStateByToken(futuresInstrumentToken);
        if (futuresStateOpt.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    Set.of(),
                    Duration.ZERO,
                    policy.getMaxSpotFuturesSkew(),
                    "No FuturesMarketState found for token=" + futuresInstrumentToken
            );
        }

        FuturesMarketState futuresState = futuresStateOpt.get();
        Optional<UnderlyingMarketState> spotStateOpt = marketStateService.getUnderlyingState(futuresState.underlyingSymbol());
        if (spotStateOpt.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    Set.of(),
                    Duration.ZERO,
                    policy.getMaxSpotFuturesSkew(),
                    "No UnderlyingMarketState found for underlying=" + futuresState.underlyingSymbol()
            );
        }

        return spotFuturesAligner.alignSpotAndFutures(spotStateOpt.get(), futuresState, valuationTimestamp);
    }

    /**
     * Builds a synchronized snapshot for an entire expiry Option Chain (for PCR, Max Pain, OI Distribution).
     */
    public SynchronizationResult buildOptionChainSnapshot(
            String underlyingSymbol,
            LocalDate expiryDate,
            Instant valuationTimestamp
    ) {
        return buildExpiryChainInternal(
                underlyingSymbol,
                expiryDate,
                CalculationTargetType.OPTION_CHAIN_PCR_AND_MAX_PAIN,
                valuationTimestamp
        );
    }

    /**
     * Builds a synchronized snapshot for an expiry Volatility Surface and Skew calculation.
     */
    public SynchronizationResult buildVolatilitySurfaceSnapshot(
            String underlyingSymbol,
            LocalDate expiryDate,
            Instant valuationTimestamp
    ) {
        return buildExpiryChainInternal(
                underlyingSymbol,
                expiryDate,
                CalculationTargetType.VOLATILITY_SURFACE_AND_SKEW,
                valuationTimestamp
        );
    }

    private SynchronizationResult buildExpiryChainInternal(
            String underlyingSymbol,
            LocalDate expiryDate,
            CalculationTargetType targetType,
            Instant valuationTimestamp
    ) {
        Optional<UnderlyingMarketState> spotStateOpt = marketStateService.getUnderlyingState(underlyingSymbol);
        if (spotStateOpt.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    Set.of(),
                    Duration.ZERO,
                    policy.getMaxAllowedSkewFor(targetType),
                    "No UnderlyingMarketState found for underlying=" + underlyingSymbol
            );
        }

        List<OptionMarketState> chainStates = marketStateService.getOptionChainStates(underlyingSymbol, expiryDate);
        FuturesMarketState matchingFutures = marketStateService
                .getFuturesStateByExpiry(underlyingSymbol, expiryDate)
                .orElse(null);
        UnderlyingMarketState vixState = marketStateService.getIndiaVixState().orElse(null);

        return optionChainAligner.alignExpiryChain(
                underlyingSymbol,
                expiryDate,
                targetType,
                spotStateOpt.get(),
                chainStates,
                matchingFutures,
                vixState,
                valuationTimestamp
        );
    }

    public List<LocalDate> getAvailableOptionExpiries(String underlyingSymbol) {
        return instrumentRegistryService.getAvailableOptionExpiries(underlyingSymbol);
    }
}