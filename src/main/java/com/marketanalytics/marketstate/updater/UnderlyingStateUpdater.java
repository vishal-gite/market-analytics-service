package com.marketanalytics.marketstate.updater;

import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityFlag;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

/**
 * Pure state transition engine for UnderlyingMetadata instruments (NIFTY 50, BANKNIFTY, INDIA VIX).
 * Enforces chronological ordering, duplicate suppression, and strict null semantics for index volume/OI/depth.
 */
@Component
public class UnderlyingStateUpdater {

    private final Duration maxFreshnessAge;

    public UnderlyingStateUpdater(
            @Value("${analytics.marketstate.max-spot-freshness-ms:5000}") long maxFreshnessMs
    ) {
        this.maxFreshnessAge = Duration.ofMillis(Math.max(500L, maxFreshnessMs));
    }

    public record UnderlyingUpdateOutcome(
            boolean stateUpdated,
            UnderlyingMarketState updatedState,
            String reason
    ) {}

    public UnderlyingUpdateOutcome applyTick(
            UnderlyingMetadata metadata,
            UnderlyingMarketState currentState,
            IncomingTickObservation tick
    ) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(tick, "tick cannot be null");

        if (tick.lastPrice() == null || tick.lastPrice().compareTo(BigDecimal.ZERO) <= 0) {
            return new UnderlyingUpdateOutcome(false, currentState, "Rejected non-positive underlying price");
        }

        Instant eventTime = tick.effectiveEventTimestamp();
        LocalDate sessionDate = eventTime.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();
        String fingerprint = buildFingerprint(tick);

        if (currentState != null) {
            InstrumentQuoteState prevQuote = currentState.quoteState();

            // 1. Duplicate Event ID or Identical Fingerprint Check
            if (tick.eventId() != null && tick.eventId().equals(prevQuote.lastProcessedEventId())) {
                return new UnderlyingUpdateOutcome(false, currentState, "Duplicate eventId ignored");
            }
            if (fingerprint.equals(prevQuote.lastObservationFingerprint())) {
                return new UnderlyingUpdateOutcome(false, currentState, "Duplicate observation fingerprint ignored");
            }

            // 2. Chronological Ordering Check (Older event must never overwrite newer state)
            Instant prevTime = prevQuote.effectiveMarketTimestamp();
            if (eventTime.isBefore(prevTime)) {
                return new UnderlyingUpdateOutcome(
                        false,
                        currentState,
                        "Out-of-order older event ignored (eventTime=" + eventTime + " < currentStateTime=" + prevTime + ")"
                );
            }
        }

        Set<QuoteQualityFlag> flags = EnumSet.noneOf(QuoteQualityFlag.class);
        Duration age = Duration.between(eventTime, tick.systemIngressTimestamp());
        QuoteQualityStatus status = QuoteQualityStatus.VALID;
        if (age.compareTo(maxFreshnessAge) > 0) {
            status = QuoteQualityStatus.STALE;
            flags.add(QuoteQualityFlag.STALE_EXCHANGE_TIMESTAMP);
        }

        long nextSequence = (currentState == null) ? 1L : currentState.quoteState().observationSequence() + 1L;

        // Index ticks never carry traded volume, OI, or 5-level order book depth -> preserve null, never 0
        InstrumentQuoteState newQuoteState = new InstrumentQuoteState(
                metadata.instrumentToken(),
                metadata.identity(),
                tick.lastPrice(),
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                tick.exchangeTimestamp(),
                tick.systemIngressTimestamp(),
                eventTime,
                null,
                null,
                sessionDate,
                tick.sourceTickType() != null ? tick.sourceTickType() : InstrumentQuoteState.SourceTickType.INDEX_QUOTE,
                status,
                flags,
                tick.eventId(),
                fingerprint,
                nextSequence,
                tick.timestampSource()
        );

        BigDecimal prevSpot = currentState != null ? currentState.spotPrice() : null;
        boolean sameSession = currentState != null && sessionDate.equals(currentState.quoteState().tradingSessionDate());

        BigDecimal sessionOpen = (sameSession && currentState.sessionOpenPrice() != null)
                ? currentState.sessionOpenPrice()
                : tick.lastPrice();
        BigDecimal sessionHigh = (sameSession && currentState.sessionHighPrice() != null)
                ? currentState.sessionHighPrice().max(tick.lastPrice())
                : tick.lastPrice();
        BigDecimal sessionLow = (sameSession && currentState.sessionLowPrice() != null)
                ? currentState.sessionLowPrice().min(tick.lastPrice())
                : tick.lastPrice();
        BigDecimal prevClose = currentState != null
                ? (sameSession ? currentState.previousSessionClosePrice() : currentState.spotPrice())
                : null;

        UnderlyingMarketState updated = new UnderlyingMarketState(
                metadata.instrumentToken(),
                metadata.identity(),
                metadata.underlyingSymbol(),
                metadata.tradingSymbol(),
                metadata,
                newQuoteState,
                tick.lastPrice(),
                prevSpot,
                sessionOpen,
                sessionHigh,
                sessionLow,
                prevClose,
                metadata.isVolatilityIndex()
        );

        return new UnderlyingUpdateOutcome(true, updated, "Underlying state updated");
    }

    private String buildFingerprint(IncomingTickObservation tick) {
        return tick.instrumentToken()
                + "|" + tick.effectiveEventTimestamp().toEpochMilli()
                + "|" + tick.lastPrice().stripTrailingZeros().toPlainString();
    }
}