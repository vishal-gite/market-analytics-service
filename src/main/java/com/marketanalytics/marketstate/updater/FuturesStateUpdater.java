package com.marketanalytics.marketstate.updater;

import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityFlag;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Pure state transition engine for FuturesContractMetadata.
 * Maintains session-scoped cumulative volume baselines, OI deltas, and bid/ask spread quality.
 */
@Component
public class FuturesStateUpdater {

    private final Duration maxQuoteFreshnessAge;

    public FuturesStateUpdater(
            @Value("${analytics.marketstate.max-futures-freshness-ms:5000}") long maxQuoteFreshnessMs
    ) {
        this.maxQuoteFreshnessAge = Duration.ofMillis(Math.max(500L, maxQuoteFreshnessMs));
    }

    public record FuturesUpdateOutcome(
            boolean stateUpdated,
            FuturesMarketState updatedState,
            String reason
    ) {}

    public FuturesUpdateOutcome applyTick(
            FuturesContractMetadata metadata,
            FuturesMarketState currentState,
            IncomingTickObservation tick
    ) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(tick, "tick cannot be null");

        if (tick.lastPrice() == null || tick.lastPrice().compareTo(BigDecimal.ZERO) <= 0) {
            return new FuturesUpdateOutcome(false, currentState, "Rejected non-positive futures price");
        }

        Instant eventTime = tick.effectiveEventTimestamp();
        LocalDate sessionDate = eventTime.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();
        String fingerprint = buildFingerprint(tick);

        InstrumentQuoteState prevQuote = currentState != null ? currentState.quoteState() : null;

        if (prevQuote != null) {
            // 1. Duplicate suppression
            if (tick.eventId() != null && tick.eventId().equals(prevQuote.lastProcessedEventId())) {
                return new FuturesUpdateOutcome(false, currentState, "Duplicate eventId ignored");
            }
            if (fingerprint.equals(prevQuote.lastObservationFingerprint())) {
                return new FuturesUpdateOutcome(false, currentState, "Duplicate observation fingerprint ignored");
            }

            // 2. Chronological ordering check
            Instant prevTime = prevQuote.effectiveMarketTimestamp();
            if (eventTime.isBefore(prevTime)) {
                return new FuturesUpdateOutcome(
                        false,
                        currentState,
                        "Out-of-order older futures tick ignored (eventTime=" + eventTime + " < currentStateTime=" + prevTime + ")"
                );
            }
        }

        Set<QuoteQualityFlag> flags = EnumSet.noneOf(QuoteQualityFlag.class);
        boolean sameSession = prevQuote != null && sessionDate.equals(prevQuote.tradingSessionDate());

        // 3. Cumulative Volume & Monotonicity Check
        Long effectiveCumulativeVol;
        Long sessionBaselineVol;
        Long intervalVolumeDelta;
        boolean volumeRegression = false;

        if (tick.cumulativeVolume() != null && tick.cumulativeVolume() >= 0L) {
            effectiveCumulativeVol = tick.cumulativeVolume();
            if (!sameSession || prevQuote.cumulativeVolume() == null) {
                sessionBaselineVol = effectiveCumulativeVol;
                intervalVolumeDelta = 0L;
                if (prevQuote != null && !sameSession) {
                    flags.add(QuoteQualityFlag.VOLUME_SESSION_RESET);
                }
            } else if (effectiveCumulativeVol >= prevQuote.cumulativeVolume()) {
                sessionBaselineVol = prevQuote.sessionBaselineVolume() != null
                        ? prevQuote.sessionBaselineVolume()
                        : prevQuote.cumulativeVolume();
                intervalVolumeDelta = effectiveCumulativeVol - prevQuote.cumulativeVolume();
            } else {
                volumeRegression = true;
                flags.add(QuoteQualityFlag.VOLUME_REGRESSION_DETECTED);
                sessionBaselineVol = effectiveCumulativeVol;
                intervalVolumeDelta = 0L;
            }
        } else {
            effectiveCumulativeVol = sameSession ? prevQuote.cumulativeVolume() : null;
            sessionBaselineVol = sameSession ? prevQuote.sessionBaselineVolume() : null;
            intervalVolumeDelta = null;
            flags.add(QuoteQualityFlag.MISSING_VOLUME);
        }

        // 4. Null-Safe Open Interest Preservation
        Long effectiveOi;
        Long previousOi;
        Long oiDelta;
        Instant lastValidOiTime;

        if (tick.openInterest() != null && tick.openInterest() >= 0L) {
            effectiveOi = tick.openInterest();
            previousOi = (sameSession && prevQuote != null && prevQuote.openInterest() != null)
                    ? prevQuote.openInterest()
                    : effectiveOi;
            oiDelta = effectiveOi - previousOi;
            lastValidOiTime = eventTime;
        } else if (sameSession && prevQuote != null && prevQuote.openInterest() != null) {
            effectiveOi = prevQuote.openInterest();
            previousOi = prevQuote.previousOpenInterest();
            oiDelta = 0L;
            lastValidOiTime = prevQuote.lastValidOiTimestamp();
            flags.add(QuoteQualityFlag.OI_RETAINED_FROM_PRIOR_TICK);
        } else {
            effectiveOi = null;
            previousOi = null;
            oiDelta = null;
            lastValidOiTime = null;
            flags.add(QuoteQualityFlag.MISSING_OPEN_INTEREST);
        }

        Long effectiveOiHigh = tick.oiDayHigh() != null
                ? tick.oiDayHigh()
                : (sameSession && prevQuote != null ? prevQuote.oiDayHigh() : null);
        Long effectiveOiLow = tick.oiDayLow() != null
                ? tick.oiDayLow()
                : (sameSession && prevQuote != null ? prevQuote.oiDayLow() : null);

        // 5. Order Book Depth Preservation
        List<DepthLevel> effectiveBids;
        List<DepthLevel> effectiveAsks;
        Instant lastValidDepthTime;

        boolean incomingHasDepth = tick.bidLevels() != null && !tick.bidLevels().isEmpty()
                && tick.askLevels() != null && !tick.askLevels().isEmpty();

        if (incomingHasDepth) {
            effectiveBids = tick.bidLevels();
            effectiveAsks = tick.askLevels();
            lastValidDepthTime = eventTime;
        } else if (sameSession && prevQuote != null && prevQuote.hasOrderBookDepth()) {
            effectiveBids = prevQuote.bidLevels();
            effectiveAsks = prevQuote.askLevels();
            lastValidDepthTime = prevQuote.lastValidDepthTimestamp();
            flags.add(QuoteQualityFlag.DEPTH_RETAINED_FROM_PRIOR_TICK);
        } else {
            effectiveBids = null;
            effectiveAsks = null;
            lastValidDepthTime = null;
            flags.add(QuoteQualityFlag.MISSING_ORDER_BOOK_DEPTH);
        }

        // 6. Quote Quality Status
        QuoteQualityStatus qualityStatus = evaluateQuoteQuality(
                eventTime,
                tick.systemIngressTimestamp(),
                effectiveBids,
                effectiveAsks,
                volumeRegression,
                flags
        );

        Integer effectiveLastQty = tick.lastTradedQuantity() != null
                ? tick.lastTradedQuantity()
                : (sameSession && prevQuote != null ? prevQuote.lastTradedQuantity() : null);
        BigDecimal effectiveAvgPrice = tick.averagePrice() != null
                ? tick.averagePrice()
                : (sameSession && prevQuote != null ? prevQuote.averagePrice() : null);
        Integer effectiveBuyQty = tick.totalBuyQuantity() != null
                ? tick.totalBuyQuantity()
                : (sameSession && prevQuote != null ? prevQuote.totalBuyQuantity() : null);
        Integer effectiveSellQty = tick.totalSellQuantity() != null
                ? tick.totalSellQuantity()
                : (sameSession && prevQuote != null ? prevQuote.totalSellQuantity() : null);

        long nextSequence = (prevQuote == null) ? 1L : prevQuote.observationSequence() + 1L;

        InstrumentQuoteState newQuoteState = new InstrumentQuoteState(
                metadata.instrumentToken(),
                metadata.identity(),
                tick.lastPrice(),
                effectiveLastQty,
                effectiveCumulativeVol,
                sessionBaselineVol,
                intervalVolumeDelta,
                effectiveAvgPrice,
                effectiveOi,
                previousOi,
                oiDelta,
                effectiveOiHigh,
                effectiveOiLow,
                effectiveBuyQty,
                effectiveSellQty,
                effectiveBids,
                effectiveAsks,
                tick.exchangeTimestamp(),
                tick.systemIngressTimestamp(),
                eventTime,
                lastValidDepthTime,
                lastValidOiTime,
                sessionDate,
                tick.sourceTickType() != null ? tick.sourceTickType() : InstrumentQuoteState.SourceTickType.FULL,
                qualityStatus,
                flags,
                tick.eventId(),
                fingerprint,
                nextSequence,
                tick.timestampSource()
        );

        FuturesMarketState updatedState = new FuturesMarketState(
                metadata.instrumentToken(),
                metadata.identity(),
                metadata,
                newQuoteState
        );

        return new FuturesUpdateOutcome(true, updatedState, "Futures state updated");
    }

    private QuoteQualityStatus evaluateQuoteQuality(
            Instant eventTime,
            Instant ingressTime,
            List<DepthLevel> bids,
            List<DepthLevel> asks,
            boolean volumeRegression,
            Set<QuoteQualityFlag> flags
    ) {
        if (volumeRegression) {
            return QuoteQualityStatus.VOLUME_REGRESSION;
        }

        Duration age = Duration.between(eventTime, ingressTime);
        if (age.compareTo(maxQuoteFreshnessAge) > 0) {
            flags.add(QuoteQualityFlag.STALE_EXCHANGE_TIMESTAMP);
            return QuoteQualityStatus.STALE;
        }

        if (bids == null || bids.isEmpty() || asks == null || asks.isEmpty()) {
            return QuoteQualityStatus.PARTIAL;
        }

        DepthLevel bestBid = bids.getFirst();
        DepthLevel bestAsk = asks.getFirst();
        boolean bidValid = bestBid.isPopulated();
        boolean askValid = bestAsk.isPopulated();

        if (!bidValid && !askValid) {
            flags.add(QuoteQualityFlag.MISSING_ORDER_BOOK_DEPTH);
            return QuoteQualityStatus.PARTIAL;
        }
        if (bidValid && !askValid) {
            flags.add(QuoteQualityFlag.ONE_SIDED_BID_ONLY);
            return QuoteQualityStatus.ONE_SIDED_BOOK;
        }
        if (!bidValid) {
            flags.add(QuoteQualityFlag.ONE_SIDED_ASK_ONLY);
            return QuoteQualityStatus.ONE_SIDED_BOOK;
        }
        if (bestAsk.price().compareTo(bestBid.price()) < 0) {
            flags.add(QuoteQualityFlag.CROSSED_OR_LOCKED_MARKET);
            return QuoteQualityStatus.CROSSED_BOOK;
        }

        flags.add(QuoteQualityFlag.FRESH_TWO_SIDED_QUOTE);
        return QuoteQualityStatus.VALID;
    }

    private String buildFingerprint(IncomingTickObservation tick) {
        String bestBidStr = (tick.bidLevels() != null && !tick.bidLevels().isEmpty())
                ? tick.bidLevels().getFirst().price().stripTrailingZeros().toPlainString() + ":" + tick.bidLevels().getFirst().quantity()
                : "nb";
        String bestAskStr = (tick.askLevels() != null && !tick.askLevels().isEmpty())
                ? tick.askLevels().getFirst().price().stripTrailingZeros().toPlainString() + ":" + tick.askLevels().getFirst().quantity()
                : "na";

        return tick.instrumentToken()
                + "|" + tick.effectiveEventTimestamp().toEpochMilli()
                + "|" + tick.lastPrice().stripTrailingZeros().toPlainString()
                + "|" + tick.cumulativeVolume()
                + "|" + tick.openInterest()
                + "|" + bestBidStr
                + "|" + bestAskStr;
    }
}