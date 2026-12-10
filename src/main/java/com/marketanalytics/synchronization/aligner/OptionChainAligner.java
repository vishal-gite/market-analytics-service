package com.marketanalytics.synchronization.aligner;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.ObservationReference;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationFlag;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.AlignedStrikePair;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.CalculationTargetType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.UUID;

/**
 * Aligns an entire single-expiry Option Chain (CE and PE pairs across listed strikes)
 * with the underlying Spot state for PCR, Max Pain, OI Concentration, and IV Surface/Skew calculations.
 */
@Component
public class OptionChainAligner {

    private final InstrumentRegistryService instrumentRegistryService;
    private final DataFreshnessEvaluator freshnessEvaluator;
    private final StaleObservationPolicy policy;

    public OptionChainAligner(
            InstrumentRegistryService instrumentRegistryService,
            DataFreshnessEvaluator freshnessEvaluator,
            StaleObservationPolicy policy
    ) {
        this.instrumentRegistryService = instrumentRegistryService;
        this.freshnessEvaluator = freshnessEvaluator;
        this.policy = policy;
    }

    public SynchronizationResult alignExpiryChain(
            String underlyingSymbol,
            LocalDate expiryDate,
            CalculationTargetType targetType,
            UnderlyingMarketState underlyingState,
            List<OptionMarketState> currentChainStates,
            FuturesMarketState optionalFuturesState,
            UnderlyingMarketState optionalIndiaVixState,
            Instant valuationTimestamp
    ) {
        CalculationTargetType effectiveTarget = targetType != null
                ? targetType
                : CalculationTargetType.OPTION_CHAIN_PCR_AND_MAX_PAIN;
        Duration maxAllowedSkew = policy.getMaxAllowedSkewFor(effectiveTarget);
        Set<SynchronizationFlag> flags = EnumSet.noneOf(SynchronizationFlag.class);

        if (underlyingState == null || expiryDate == null) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Missing underlying spot state or target expiryDate for option chain alignment"
            );
        }

        // 1. Retrieve authoritative listed strikes & contracts from Module 2 (never invent strikes mathematically)
        NavigableSet<BigDecimal> listedStrikes = instrumentRegistryService.getAvailableStrikes(underlyingSymbol, expiryDate);
        List<OptionContractMetadata> listedContracts = instrumentRegistryService.getOptionChainContracts(underlyingSymbol, expiryDate);

        if (listedStrikes.isEmpty() || listedContracts.isEmpty()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "No listed option contracts found in Instrument Master for " + underlyingSymbol + " expiry " + expiryDate
            );
        }

        Map<Long, OptionMarketState> stateByToken = new HashMap<>();
        if (currentChainStates != null) {
            for (OptionMarketState state : currentChainStates) {
                if (expiryDate.equals(state.expiryDate())
                        && underlyingState.underlyingSymbol().equalsIgnoreCase(state.underlyingSymbol())) {
                    stateByToken.put(state.instrumentToken(), state);
                }
            }
        }

        Instant spotTime = underlyingState.exchangeTimestamp();
        Instant latestMarketTime = spotTime;
        Instant latestIngressTime = underlyingState.ingressTimestamp();
        for (OptionMarketState optState : stateByToken.values()) {
            if (optState.exchangeTimestamp().isAfter(latestMarketTime)) {
                latestMarketTime = optState.exchangeTimestamp();
            }
            if (optState.quoteState().ingressTimestamp().isAfter(latestIngressTime)) {
                latestIngressTime = optState.quoteState().ingressTimestamp();
            }
        }

        // 2. Index listed CE and PE contracts by exact strike
        Map<BigDecimal, OptionContractMetadata> callContractsByStrike = new HashMap<>();
        Map<BigDecimal, OptionContractMetadata> putContractsByStrike = new HashMap<>();
        for (OptionContractMetadata contract : listedContracts) {
            BigDecimal normStrike = contract.strikePrice().stripTrailingZeros();
            if (contract.optionType() == OptionType.CE) {
                callContractsByStrike.put(normStrike, contract);
            } else if (contract.optionType() == OptionType.PE) {
                putContractsByStrike.put(normStrike, contract);
            }
        }

        // 3. Pair CE and PE per listed strike and evaluate alignment & freshness
        List<AlignedStrikePair> alignedPairs = new ArrayList<>(listedStrikes.size());
        List<ObservationReference> references = new ArrayList<>(listedContracts.size() + 3);
        references.add(ObservationReference.fromUnderlyingState(underlyingState));

        int completeFreshPairs = 0;
        boolean anyIncompleteStrike = false;
        Duration maxObservedSkew = Duration.ZERO;

        for (BigDecimal rawStrike : listedStrikes) {
            BigDecimal strike = rawStrike.stripTrailingZeros();
            OptionContractMetadata ceContract = callContractsByStrike.get(strike);
            OptionContractMetadata peContract = putContractsByStrike.get(strike);

            OptionMarketState ceState = ceContract != null ? stateByToken.get(ceContract.instrumentToken()) : null;
            OptionMarketState peState = peContract != null ? stateByToken.get(peContract.instrumentToken()) : null;

            if (ceState != null) {
                references.add(ObservationReference.fromOptionState(ceState));
            }
            if (peState != null) {
                references.add(ObservationReference.fromOptionState(peState));
            }

            boolean ceFresh = ceState != null && freshnessEvaluator.evaluateOptionChainMember(ceState, latestMarketTime).fresh();
            boolean peFresh = peState != null && freshnessEvaluator.evaluateOptionChainMember(peState, latestMarketTime).fresh();

            Duration callPutSkew = (ceState != null && peState != null)
                    ? freshnessEvaluator.computeAbsoluteSkew(ceState.exchangeTimestamp(), peState.exchangeTimestamp())
                    : Duration.ZERO;

            Duration ceSpotSkew = ceState != null
                    ? freshnessEvaluator.computeAbsoluteSkew(spotTime, ceState.exchangeTimestamp())
                    : Duration.ZERO;
            Duration peSpotSkew = peState != null
                    ? freshnessEvaluator.computeAbsoluteSkew(spotTime, peState.exchangeTimestamp())
                    : Duration.ZERO;
            Duration pairMaxSpotSkew = ceSpotSkew.compareTo(peSpotSkew) >= 0 ? ceSpotSkew : peSpotSkew;

            if (pairMaxSpotSkew.compareTo(maxObservedSkew) > 0) {
                maxObservedSkew = pairMaxSpotSkew;
            }

            AlignedStrikePair pair = new AlignedStrikePair(
                    strike,
                    ceContract,
                    peContract,
                    ceState,
                    peState,
                    ceFresh,
                    peFresh,
                    callPutSkew,
                    pairMaxSpotSkew
            );
            alignedPairs.add(pair);

            if (pair.isPairCompleteAndFresh()) {
                completeFreshPairs++;
            } else {
                anyIncompleteStrike = true;
            }
        }

        if (optionalFuturesState != null) {
            references.add(ObservationReference.fromFuturesState(optionalFuturesState));
        }
        if (optionalIndiaVixState != null) {
            references.add(ObservationReference.fromUnderlyingState(optionalIndiaVixState));
        }

        if (anyIncompleteStrike) {
            flags.add(SynchronizationFlag.INCOMPLETE_STRIKE_PAIRS_PRESENT);
        }

        int totalStrikes = listedStrikes.size();
        double coverageRatio = totalStrikes > 0 ? ((double) completeFreshPairs / (double) totalStrikes) : 0.0;
        boolean meetsCoverageThreshold = coverageRatio >= policy.getMinValidOptionChainPairCoverage();
        if (!meetsCoverageThreshold) {
            flags.add(SynchronizationFlag.CHAIN_COVERAGE_BELOW_THRESHOLD);
        }

        Instant effectiveValuationTime = valuationTimestamp != null ? valuationTimestamp : Instant.now();

        SynchronizedMarketSnapshot snapshot = new SynchronizedMarketSnapshot(
                UUID.randomUUID(),
                effectiveTarget,
                underlyingState.underlyingSymbol(),
                expiryDate,
                latestMarketTime,
                spotTime,
                latestIngressTime,
                effectiveValuationTime,
                null,
                maxObservedSkew,
                underlyingState,
                optionalIndiaVixState,
                null,
                optionalFuturesState,
                alignedPairs,
                totalStrikes,
                completeFreshPairs,
                coverageRatio,
                references
        );

        if (completeFreshPairs == 0) {
            return new SynchronizationResult(
                    SynchronizationStatus.REJECTED_INSUFFICIENT_CHAIN_COVERAGE,
                    flags,
                    maxObservedSkew,
                    maxAllowedSkew,
                    snapshot,
                    "0 complete & fresh strike pairs available for " + underlyingSymbol + " expiry " + expiryDate
            );
        }

        SynchronizationStatus status = meetsCoverageThreshold
                ? SynchronizationStatus.SYNCHRONIZED_VALID
                : SynchronizationStatus.DEGRADED_PARTIAL;

        return new SynchronizationResult(
                status,
                flags,
                maxObservedSkew,
                maxAllowedSkew,
                snapshot,
                String.format("Aligned option chain for %s [%s]: %d/%d complete pairs (coverage=%.2f%%)",
                        underlyingSymbol, expiryDate, completeFreshPairs, totalStrikes, coverageRatio * 100.0)
        );
    }
}