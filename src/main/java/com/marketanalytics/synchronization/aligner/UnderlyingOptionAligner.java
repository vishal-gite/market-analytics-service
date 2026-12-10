package com.marketanalytics.synchronization.aligner;

import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import com.marketanalytics.marketstate.model.OptionMarketState;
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
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Aligns an OptionMarketState with its corresponding UnderlyingMarketState (and optional FuturesMarketState)
 * for Black-Scholes-Merton, Black-76, and Greeks calculations.
 */
@Component
public class UnderlyingOptionAligner {

    private static final Logger log = LoggerFactory.getLogger(UnderlyingOptionAligner.class);
    private static final long TIMESTAMP_DIAGNOSTIC_LOG_INTERVAL_MS = 60_000L;
    private static final int MAX_TIMESTAMP_DIAGNOSTIC_LOG_KEYS = 4096;

    private record TimestampPair(
            Instant left,
            Instant right,
            boolean usedIngressFallback,
            boolean domainMismatch,
            boolean missingMetadata,
            String unavailableReason
    ) {
        private boolean comparable() {
            return left != null && right != null && unavailableReason == null;
        }
    }

    private final DataFreshnessEvaluator freshnessEvaluator;
    private final StaleObservationPolicy policy;
    private final MeterRegistry meterRegistry;
    private final Map<Long, Long> lastTimestampDiagnosticLogAt = new HashMap<>();

    public UnderlyingOptionAligner(
            DataFreshnessEvaluator freshnessEvaluator,
            StaleObservationPolicy policy,
            MeterRegistry meterRegistry
    ) {
        this.freshnessEvaluator = freshnessEvaluator;
        this.policy = policy;
        this.meterRegistry = meterRegistry;
    }

    public SynchronizationResult alignForPricingAndGreeks(
            UnderlyingMarketState underlyingState,
            OptionMarketState optionState,
            FuturesMarketState optionalFuturesState,
            UnderlyingMarketState optionalIndiaVixState,
            Instant valuationTimestamp
    ) {
        Set<SynchronizationFlag> flags = EnumSet.noneOf(SynchronizationFlag.class);
        Duration maxAllowedSkew = policy.getMaxSpotOptionSkew();

        if (underlyingState == null || optionState == null) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Missing required underlying spot or option market state"
            );
        }

        if (!underlyingState.underlyingSymbol().equalsIgnoreCase(optionState.underlyingSymbol())) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Underlying mismatch: spot=" + underlyingState.underlyingSymbol() + " vs option=" + optionState.underlyingSymbol()
            );
        }

        Instant effectiveValuationTime = valuationTimestamp != null ? valuationTimestamp : Instant.now();
        InstrumentQuoteState spotQuote = underlyingState.quoteState();
        InstrumentQuoteState optionQuote = optionState.quoteState();
        TimestampPair spotOptionTimestamps = resolveComparableTimestamps(spotQuote, optionQuote);
        recordTimestampDiagnostics(spotOptionTimestamps, underlyingState.underlyingSymbol(), flags);
        if (spotOptionTimestamps.domainMismatch() || !spotOptionTimestamps.comparable()) {
            logTimestampDomainDiagnostic(underlyingState, optionState, spotOptionTimestamps);
        }
        if (!spotOptionTimestamps.comparable()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_MISSING_INPUTS,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    spotOptionTimestamps.unavailableReason()
            );
        }
        Instant marketAsOfTime = laterOf(spotOptionTimestamps.left(), spotOptionTimestamps.right());

        // 1. Evaluate Spot and Option Freshness relative to the requested valuation time.
        FreshnessCheckResult spotFreshness = freshnessEvaluator.evaluateUnderlyingSpot(underlyingState, effectiveValuationTime);
        if (!spotFreshness.fresh()) {
            increment("stale_spot", underlyingState.underlyingSymbol());
            if (spotFreshness.age().isNegative()) {
                increment("future_timestamp", underlyingState.underlyingSymbol());
            }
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

        FreshnessCheckResult optionFreshness = freshnessEvaluator.evaluateOptionQuote(optionState, effectiveValuationTime);
        if (!optionFreshness.fresh()) {
            increment("stale_option", underlyingState.underlyingSymbol());
            if (optionFreshness.age().isNegative()) {
                increment("future_timestamp", underlyingState.underlyingSymbol());
            }
            flags.add(SynchronizationFlag.OPTION_QUOTE_STALE);
            if (policy.isRejectStalePricingInputs()) {
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_STALE_DERIVATIVE,
                        flags,
                        optionFreshness.age(),
                        maxAllowedSkew,
                        optionFreshness.reason()
                );
            }
        }

        // 2. Check Quote Quality (Crossed book is never valid for primary pricing)
        QuoteQualityStatus optQuality = optionState.quoteState().quoteQualityStatus();
        if (optQuality == QuoteQualityStatus.CROSSED_BOOK
                || optQuality == QuoteQualityStatus.INVALID
                || optQuality == QuoteQualityStatus.ONE_SIDED_BOOK
                || !optionState.quoteState().hasValidTwoSidedBestQuote()) {
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_INVALID_QUOTE_QUALITY,
                    flags,
                    Duration.ZERO,
                    maxAllowedSkew,
                    "Option quote quality is invalid for pricing: " + optQuality
            );
        }

        // 3. Evaluate Spot-Option Timestamp Skew |t_spot - t_option|
        Duration spotOptionSkew = freshnessEvaluator.computeAbsoluteSkew(
                spotOptionTimestamps.left(), spotOptionTimestamps.right());
        if (spotOptionSkew.compareTo(maxAllowedSkew) > 0) {
            increment("genuine_timestamp_skew", underlyingState.underlyingSymbol());
            flags.add(SynchronizationFlag.SPOT_OPTION_SKEW_EXCEEDED);
            if (policy.isRejectStalePricingInputs()) {
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_EXCESSIVE_SKEW,
                        flags,
                        spotOptionSkew,
                        maxAllowedSkew,
                        "Spot-Option timestamp skew (" + spotOptionSkew.toMillis() + "ms) exceeds maxAllowed (" + maxAllowedSkew.toMillis() + "ms)"
                );
            }
        } else {
            flags.add(SynchronizationFlag.SPOT_OPTION_ALIGNED);
        }

        // 4. Check Depth & OI sub-freshness flags
        FreshnessCheckResult depthFreshness = freshnessEvaluator.evaluateOptionDepth(optionState, effectiveValuationTime);
        if (!depthFreshness.fresh()) {
            increment("stale_depth", underlyingState.underlyingSymbol());
            if (depthFreshness.age().isNegative()) {
                increment("future_timestamp", underlyingState.underlyingSymbol());
            }
            flags.add(SynchronizationFlag.OPTION_DEPTH_STALE_OR_MISSING);
            return SynchronizationResult.rejected(
                    SynchronizationStatus.REJECTED_STALE_DERIVATIVE,
                    flags,
                    depthFreshness.age(),
                    policy.getMaxOptionDepthAge(),
                    depthFreshness.reason()
            );
        }
        if (optionState.openInterest() == null) {
            flags.add(SynchronizationFlag.OPTION_OI_MISSING);
        }

        // 5. Optionally attach aligned Futures state for Black-76 / Implied Forward cross-check
        FuturesMarketState attachedFutures = null;
        if (optionalFuturesState != null
                && optionalFuturesState.underlyingSymbol().equalsIgnoreCase(underlyingState.underlyingSymbol())
                && optionalFuturesState.expiryDate().equals(optionState.expiryDate())) {
            TimestampPair spotFuturesTimestamps = resolveComparableTimestamps(
                    spotQuote, optionalFuturesState.quoteState());
            recordTimestampDiagnostics(spotFuturesTimestamps, underlyingState.underlyingSymbol(), flags);
            if (!spotFuturesTimestamps.comparable()) {
                flags.add(SynchronizationFlag.FUTURES_FORWARD_REFERENCE_UNAVAILABLE_OR_SKEWED);
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_MISSING_INPUTS,
                        flags,
                        Duration.ZERO,
                        policy.getMaxSpotFuturesSkew(),
                        spotFuturesTimestamps.unavailableReason()
                );
            }
            Duration spotFuturesSkew = freshnessEvaluator.computeAbsoluteSkew(
                    spotFuturesTimestamps.left(), spotFuturesTimestamps.right());
            boolean futuresFresh = optionalFuturesState.isFreshAt(
                    effectiveValuationTime,
                    policy.getMaxFuturesQuoteAge()
            );
            if (!futuresFresh) {
                flags.add(SynchronizationFlag.FUTURES_FORWARD_REFERENCE_UNAVAILABLE_OR_SKEWED);
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_STALE_DERIVATIVE,
                        flags,
                        Duration.between(optionalFuturesState.exchangeTimestamp(), effectiveValuationTime),
                        policy.getMaxFuturesQuoteAge(),
                        "Exact-expiry futures quote is stale"
                );
            }
            if (spotFuturesSkew.compareTo(policy.getMaxSpotFuturesSkew()) > 0) {
                increment("genuine_timestamp_skew", underlyingState.underlyingSymbol());
                flags.add(SynchronizationFlag.SPOT_FUTURES_SKEW_EXCEEDED);
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_EXCESSIVE_SKEW,
                        flags,
                        spotFuturesSkew,
                        policy.getMaxSpotFuturesSkew(),
                        "Spot-Futures timestamp skew (" + spotFuturesSkew.toMillis()
                                + "ms) exceeds maxAllowed ("
                                + policy.getMaxSpotFuturesSkew().toMillis() + "ms)"
                );
            }
            TimestampPair optionFuturesTimestamps = resolveComparableTimestamps(
                    optionQuote, optionalFuturesState.quoteState());
            recordTimestampDiagnostics(optionFuturesTimestamps, underlyingState.underlyingSymbol(), flags);
            if (!optionFuturesTimestamps.comparable()) {
                flags.add(SynchronizationFlag.FUTURES_FORWARD_REFERENCE_UNAVAILABLE_OR_SKEWED);
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_MISSING_INPUTS,
                        flags,
                        Duration.ZERO,
                        policy.getMaxOptionFuturesSkew(),
                        optionFuturesTimestamps.unavailableReason()
                );
            }
            Duration optionFuturesSkew = freshnessEvaluator.computeAbsoluteSkew(
                    optionFuturesTimestamps.left(), optionFuturesTimestamps.right());
            if (optionFuturesSkew.compareTo(policy.getMaxOptionFuturesSkew()) > 0) {
                increment("genuine_timestamp_skew", underlyingState.underlyingSymbol());
                flags.add(SynchronizationFlag.OPTION_FUTURES_SKEW_EXCEEDED);
                return SynchronizationResult.rejected(
                        SynchronizationStatus.REJECTED_EXCESSIVE_SKEW,
                        flags,
                        optionFuturesSkew,
                        policy.getMaxOptionFuturesSkew(),
                        "Option-Futures timestamp skew (" + optionFuturesSkew.toMillis()
                                + "ms) exceeds maxAllowed ("
                                + policy.getMaxOptionFuturesSkew().toMillis() + "ms)"
                );
            }
            attachedFutures = optionalFuturesState;
            flags.add(SynchronizationFlag.FUTURES_FORWARD_REFERENCE_ATTACHED);
            if (spotOptionTimestamps.usedIngressFallback()
                    == spotFuturesTimestamps.usedIngressFallback()) {
                Instant futuresComparisonTime = spotFuturesTimestamps.right();
                if (futuresComparisonTime.isAfter(marketAsOfTime)) {
                    marketAsOfTime = futuresComparisonTime;
                }
            }
        }

        // 6. Build Provenance References & 5-Timestamp Snapshot
        List<ObservationReference> references = new ArrayList<>(4);
        references.add(ObservationReference.fromUnderlyingState(underlyingState));
        references.add(ObservationReference.fromOptionState(optionState));
        if (attachedFutures != null) {
            references.add(ObservationReference.fromFuturesState(attachedFutures));
        }
        if (optionalIndiaVixState != null) {
            references.add(ObservationReference.fromUnderlyingState(optionalIndiaVixState));
        }

        Instant sourceReceivedTime = optionState.quoteState().ingressTimestamp().isAfter(underlyingState.ingressTimestamp())
                ? optionState.quoteState().ingressTimestamp()
                : underlyingState.ingressTimestamp();
        if (attachedFutures != null
                && attachedFutures.quoteState().ingressTimestamp().isAfter(sourceReceivedTime)) {
            sourceReceivedTime = attachedFutures.quoteState().ingressTimestamp();
        }
        Instant sourceEventTime = marketAsOfTime;

        SynchronizedMarketSnapshot snapshot = new SynchronizedMarketSnapshot(
                UUID.randomUUID(),
                CalculationTargetType.IMPLIED_VOLATILITY_AND_GREEKS,
                underlyingState.underlyingSymbol(),
                optionState.expiryDate(),
                marketAsOfTime,
                sourceEventTime,
                sourceReceivedTime,
                effectiveValuationTime,
                null,
                spotOptionSkew,
                underlyingState,
                optionalIndiaVixState,
                optionState,
                attachedFutures,
                List.of(),
                0,
                0,
                0.0,
                references
        );

        boolean strictlyValid = flags.contains(SynchronizationFlag.SPOT_OPTION_ALIGNED)
                && !flags.contains(SynchronizationFlag.UNDERLYING_SPOT_STALE)
                && !flags.contains(SynchronizationFlag.OPTION_QUOTE_STALE);

        SynchronizationStatus finalStatus = strictlyValid
                ? SynchronizationStatus.SYNCHRONIZED_VALID
                : SynchronizationStatus.DEGRADED_PARTIAL;

        return new SynchronizationResult(
                finalStatus,
                flags,
                spotOptionSkew,
                maxAllowedSkew,
                snapshot,
                "Synchronized Spot and Option snapshot built (skew=" + spotOptionSkew.toMillis() + "ms)"
        );
    }

    private void increment(String metric, String underlying) {
        Counter.builder("analytics.synchronization." + metric)
                .tag("underlying", underlying)
                .register(meterRegistry)
                .increment();
    }

    private void logTimestampDomainDiagnostic(
            UnderlyingMarketState underlying,
            OptionMarketState option,
            TimestampPair timestamps
    ) {
        long now = System.currentTimeMillis();
        synchronized (lastTimestampDiagnosticLogAt) {
            Long lastLoggedAt = lastTimestampDiagnosticLogAt.get(option.instrumentToken());
            if (lastLoggedAt != null && now - lastLoggedAt < TIMESTAMP_DIAGNOSTIC_LOG_INTERVAL_MS) {
                return;
            }
            lastTimestampDiagnosticLogAt.put(option.instrumentToken(), now);
            if (lastTimestampDiagnosticLogAt.size() > MAX_TIMESTAMP_DIAGNOSTIC_LOG_KEYS) {
                lastTimestampDiagnosticLogAt.entrySet().removeIf(entry ->
                        now - entry.getValue() >= TIMESTAMP_DIAGNOSTIC_LOG_INTERVAL_MS);
                while (lastTimestampDiagnosticLogAt.size() > MAX_TIMESTAMP_DIAGNOSTIC_LOG_KEYS) {
                    lastTimestampDiagnosticLogAt.remove(lastTimestampDiagnosticLogAt.keySet().iterator().next());
                }
            }
        }
        log.warn("Spot-option timestamp domains differ or are incomparable [underlying={}, spotToken={}, optionToken={}, spotSource={}, optionSource={}, comparable={}]",
                underlying.underlyingSymbol(), underlying.instrumentToken(), option.instrumentToken(),
                timestampSource(underlying.quoteState()), timestampSource(option.quoteState()),
                timestamps.comparable());
    }

    private InstrumentQuoteState.MarketTimestampSource timestampSource(InstrumentQuoteState quote) {
        if (quote.timestampSource() != null) {
            return quote.timestampSource();
        }
        return quote.exchangeTimestamp() != null
                ? InstrumentQuoteState.MarketTimestampSource.EXCHANGE_WIRE
                : InstrumentQuoteState.MarketTimestampSource.INGRESS_FALLBACK;
    }

    private TimestampPair resolveComparableTimestamps(
            InstrumentQuoteState left,
            InstrumentQuoteState right
    ) {
        InstrumentQuoteState.MarketTimestampSource leftSource = timestampSource(left);
        InstrumentQuoteState.MarketTimestampSource rightSource = timestampSource(right);
        boolean leftExchange = leftSource.hasReliableExchangeTimestamp();
        boolean rightExchange = rightSource.hasReliableExchangeTimestamp();
        boolean domainMismatch = leftExchange != rightExchange;
        boolean missingMetadata = hasMissingTimestampMetadata(leftSource)
                || hasMissingTimestampMetadata(rightSource);

        if ((leftExchange && left.exchangeTimestamp() == null)
                || (rightExchange && right.exchangeTimestamp() == null)) {
            return new TimestampPair(null, null, false, domainMismatch, true,
                "Reliable exchange timestamp metadata is present without its timestamp value");
        }
        if (leftExchange && rightExchange) {
            return new TimestampPair(left.exchangeTimestamp(), right.exchangeTimestamp(),
                false, false, missingMetadata, null);
        }
        if (!canCompareUsingIngress(leftSource) || !canCompareUsingIngress(rightSource)) {
            return new TimestampPair(null, null, false, domainMismatch, missingMetadata,
                "Market observations use incompatible event/processing timestamp domains; no comparable timestamp is available");
        }
        if (left.ingressTimestamp() == null || right.ingressTimestamp() == null) {
            return new TimestampPair(null, null, true, domainMismatch, true,
                "Market observations have no comparable ingress timestamps");
        }
        return new TimestampPair(left.ingressTimestamp(), right.ingressTimestamp(),
                true, domainMismatch, missingMetadata, null);
    }

    private void recordTimestampDiagnostics(
            TimestampPair timestamps,
            String underlying,
            Set<SynchronizationFlag> flags
    ) {
        if (timestamps.domainMismatch()) {
            flags.add(SynchronizationFlag.TIMESTAMP_DOMAIN_MISMATCH);
            increment("timestamp_domain_mismatch", underlying);
        }
        if (timestamps.missingMetadata()) {
            flags.add(SynchronizationFlag.MISSING_TIMESTAMP);
            increment("missing_timestamp", underlying);
        }
        if (timestamps.usedIngressFallback()) {
            flags.add(SynchronizationFlag.TIMESTAMP_SOURCE_FALLBACK);
        }
        if (!timestamps.comparable()) {
            flags.add(SynchronizationFlag.TIMESTAMP_DOMAIN_UNCOMPARABLE);
            if (!timestamps.missingMetadata()) {
                flags.add(SynchronizationFlag.MISSING_TIMESTAMP);
                increment("missing_timestamp", underlying);
            }
        }
    }

    private boolean canCompareUsingIngress(InstrumentQuoteState.MarketTimestampSource source) {
        return source == InstrumentQuoteState.MarketTimestampSource.EXCHANGE_WIRE
                || source == InstrumentQuoteState.MarketTimestampSource.INGRESS_FALLBACK
                || source == InstrumentQuoteState.MarketTimestampSource.CLAMPED_SKEW
                || source == InstrumentQuoteState.MarketTimestampSource.MISSING;
    }

    private boolean hasMissingTimestampMetadata(InstrumentQuoteState.MarketTimestampSource source) {
        return source == InstrumentQuoteState.MarketTimestampSource.MISSING
                || source == InstrumentQuoteState.MarketTimestampSource.INGRESS_FALLBACK;
    }

    private Instant laterOf(Instant first, Instant second) {
        return first.isAfter(second) ? first : second;
    }
}