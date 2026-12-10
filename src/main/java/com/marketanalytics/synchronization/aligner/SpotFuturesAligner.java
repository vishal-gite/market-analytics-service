package com.marketanalytics.synchronization.aligner;

import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator;
import com.marketanalytics.synchronization.freshness.DataFreshnessEvaluator.FreshnessCheckResult;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.ObservationReference;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationFlag;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.CalculationTargetType;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Aligns UnderlyingMarketState and FuturesMarketState for Futures Basis, Annualized Basis, and Implied Carry.
 */
@Component
public class SpotFuturesAligner {

    private final DataFreshnessEvaluator freshnessEvaluator;
    private final StaleObservationPolicy policy;

    public SpotFuturesAligner(
            DataFreshnessEvaluator freshnessEvaluator,
            StaleObservationPolicy policy
    ) {
        this.freshnessEvaluator = freshnessEvaluator;
        this.policy = policy;
    }

    public SynchronizationResult alignSpotAndFutures(
            UnderlyingMarketState underlyingState,
            FuturesMarketState futuresState,
            Instant valuationTimestamp
    ) {
        Set<SynchronizationFlag> flags = EnumSet.noneOf(SynchronizationFlag.class);
        Duration maxAllowedSkew = policy.getMaxSpotFuturesSkew();

        if (underlyingState == null || futuresState == null) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Missing underlying spot or futures market state"
            );
        }

        if (!underlyingState.underlyingSymbol().equalsIgnoreCase(futuresState.underlyingSymbol())) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_EXPIRY_MISMATCH,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Underlying mismatch between spot (" + underlyingState.underlyingSymbol() + ") and futures (" + futuresState.underlyingSymbol() + ")"
            );
        }

        Instant spotTime = underlyingState.exchangeTimestamp();
        Instant futuresTime = futuresState.exchangeTimestamp();
        Instant marketAsOfTime = spotTime.isAfter(futuresTime) ? spotTime : futuresTime;
        Instant effectiveValuationTime = valuationTimestamp != null ? valuationTimestamp : Instant.now();

        LocalDate marketAsOfDate = marketAsOfTime.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();
        if (futuresState.expiryDate().isBefore(marketAsOfDate)) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_EXPIRY_MISMATCH,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Futures contract is already expired: expiry=" + futuresState.expiryDate() + ", asOfDate=" + marketAsOfDate
            );
        }

        FreshnessCheckResult spotFreshness = freshnessEvaluator.evaluateUnderlyingSpot(underlyingState, marketAsOfTime);
        if (!spotFreshness.fresh()) {
            flags.add(SynchronizationFlag.UNDERLYING_SPOT_STALE);
            if (policy.isRejectStalePricingInputs()) {
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_STALE_UNDERLYING,
                        flags,
                        spotFreshness.age(),
                        maxAllowedSkew,
                        spotFreshness.reason()
                );
            }
        }

        FreshnessCheckResult futuresFreshness = freshnessEvaluator.evaluateFuturesQuote(futuresState, marketAsOfTime);
        if (!futuresFreshness.fresh()) {
            flags.add(SynchronizationFlag.FUTURES_QUOTE_STALE);
            if (policy.isRejectStalePricingInputs()) {
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_STALE_DERIVATIVE,
                        flags,
                        futuresFreshness.age(),
                        maxAllowedSkew,
                        futuresFreshness.reason()
                );
            }
        }

        Duration skew = freshnessEvaluator.computeAbsoluteSkew(spotTime, futuresTime);
        if (skew.compareTo(maxAllowedSkew) > 0) {
            flags.add(SynchronizationFlag.SPOT_FUTURES_SKEW_EXCEEDED);
            if (policy.isRejectStalePricingInputs()) {
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_EXCESSIVE_SKEW,
                        flags,
                        skew,
                        maxAllowedSkew,
                        "Spot-Futures timestamp skew (" + skew.toMillis() + "ms) exceeds maxAllowed (" + maxAllowedSkew.toMillis() + "ms)"
                );
            }
        } else {
            flags.add(SynchronizationFlag.SPOT_FUTURES_ALIGNED);
        }

        List<ObservationReference> references = List.of(
                ObservationReference.fromUnderlyingState(underlyingState),
                ObservationReference.fromFuturesState(futuresState)
        );

        Instant sourceReceivedTime = futuresState.quoteState().ingressTimestamp().isAfter(underlyingState.ingressTimestamp())
                ? futuresState.quoteState().ingressTimestamp()
                : underlyingState.ingressTimestamp();

        SynchronizedMarketSnapshot snapshot = new SynchronizedMarketSnapshot(
                UUID.randomUUID(),
                CalculationTargetType.FUTURES_BASIS_AND_CARRY,
                underlyingState.underlyingSymbol(),
                futuresState.expiryDate(),
                marketAsOfTime,
                futuresTime,
                sourceReceivedTime,
                effectiveValuationTime,
                null,
                skew,
                underlyingState,
                null,
                null,
                futuresState,
                List.of(),
                0,
                0,
                0.0,
                references
        );

        boolean strictlyValid = flags.contains(SynchronizationFlag.SPOT_FUTURES_ALIGNED)
                && !flags.contains(SynchronizationFlag.UNDERLYING_SPOT_STALE)
                && !flags.contains(SynchronizationFlag.FUTURES_QUOTE_STALE);

        return new SynchronizationResult(
                strictlyValid ? SynchronizationStatus.SYNCHRONIZED_VALID : SynchronizationStatus.DEGRADED_PARTIAL,
                flags,
                skew,
                maxAllowedSkew,
                snapshot,
                "Synchronized Spot and Futures snapshot built (skew=" + skew.toMillis() + "ms)"
        );
    }
}