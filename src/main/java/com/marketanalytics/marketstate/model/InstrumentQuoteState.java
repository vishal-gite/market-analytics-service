package com.marketanalytics.marketstate.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Complete point-in-time market observation state for any instrument.
 * Preserves null semantics for unavailable fields, separates cumulative volume from interval volume,
 * and tracks per-field freshness timestamps (quote vs depth vs OI).
 */
public record InstrumentQuoteState(
        long instrumentToken,
        InstrumentIdentity instrumentIdentity,
        BigDecimal lastPrice,
        Integer lastTradedQuantity,
        Long cumulativeVolume,
        Long sessionBaselineVolume,
        Long intervalVolumeDelta,
        BigDecimal averagePrice,
        Long openInterest,
        Long previousOpenInterest,
        Long openInterestDelta,
        Long oiDayHigh,
        Long oiDayLow,
        Integer totalBuyQuantity,
        Integer totalSellQuantity,
        List<DepthLevel> bidLevels,
        List<DepthLevel> askLevels,
        Instant exchangeTimestamp,
        Instant ingressTimestamp,
        Instant lastValidObservationTimestamp,
        Instant lastValidDepthTimestamp,
        Instant lastValidOiTimestamp,
        LocalDate tradingSessionDate,
        SourceTickType sourceTickType,
        QuoteQualityStatus quoteQualityStatus,
        Set<QuoteQualityFlag> qualityFlags,
        UUID lastProcessedEventId,
        String lastObservationFingerprint,
        long observationSequence,
        MarketTimestampSource timestampSource
) implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final BigDecimal TWO = new BigDecimal("2");

    public enum SourceTickType {
        LTP,
        INDEX_QUOTE,
        QUOTE,
        FULL,
        CANDLE_BOOTSTRAP,
        UNKNOWN
    }

    public enum MarketTimestampSource {
        EXCHANGE_WIRE,
        INGRESS_FALLBACK,
        CLAMPED_SKEW,
        MISSING,
        EVENT_TIME,
        PROCESSING_TIME;

        public boolean hasReliableExchangeTimestamp() {
            return this == EXCHANGE_WIRE;
        }
    }

    public enum QuoteQualityStatus {
        VALID,
        PARTIAL,
        STALE,
        CROSSED_BOOK,
        ONE_SIDED_BOOK,
        VOLUME_REGRESSION,
        INVALID,
        UNINITIALIZED
    }

    public enum QuoteQualityFlag {
        FRESH_TWO_SIDED_QUOTE,
        MISSING_ORDER_BOOK_DEPTH,
        ONE_SIDED_BID_ONLY,
        ONE_SIDED_ASK_ONLY,
        CROSSED_OR_LOCKED_MARKET,
        MISSING_OPEN_INTEREST,
        MISSING_VOLUME,
        VOLUME_SESSION_RESET,
        VOLUME_REGRESSION_DETECTED,
        OI_RETAINED_FROM_PRIOR_TICK,
        DEPTH_RETAINED_FROM_PRIOR_TICK,
        OUT_OF_ORDER_EVENT_REJECTED,
        DUPLICATE_EVENT_IGNORED,
        STALE_EXCHANGE_TIMESTAMP,
        SYNTHETIC_SOURCE_EXCLUDED
    }

    public record DepthLevel(
            int level,
            int quantity,
            BigDecimal price,
            int orderCount
    ) implements Serializable {
        public DepthLevel {
            Objects.requireNonNull(price, "price cannot be null");
        }

        public boolean isPopulated() {
            return quantity > 0 && price.compareTo(BigDecimal.ZERO) > 0;
        }
    }

    public record IncomingTickObservation(
            UUID eventId,
            long instrumentToken,
            Instant exchangeTimestamp,
            Instant systemIngressTimestamp,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long cumulativeVolume,
            BigDecimal averagePrice,
            Long openInterest,
            Long oiDayHigh,
            Long oiDayLow,
            Integer totalBuyQuantity,
            Integer totalSellQuantity,
            List<DepthLevel> bidLevels,
            List<DepthLevel> askLevels,
            SourceTickType sourceTickType,
            MarketTimestampSource timestampSource
    ) {
        public IncomingTickObservation {
            Objects.requireNonNull(systemIngressTimestamp, "systemIngressTimestamp cannot be null");
            Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
            timestampSource = timestampSource != null
                    ? timestampSource
                    : exchangeTimestamp != null
                        ? MarketTimestampSource.EXCHANGE_WIRE
                        : MarketTimestampSource.INGRESS_FALLBACK;
            if ((timestampSource == MarketTimestampSource.EXCHANGE_WIRE
                    || timestampSource == MarketTimestampSource.EVENT_TIME)
                    && exchangeTimestamp == null) {
                throw new IllegalArgumentException(timestampSource + " requires an exchange/event timestamp");
            }
        }

        public IncomingTickObservation(
                UUID eventId,
                long instrumentToken,
                Instant exchangeTimestamp,
                Instant systemIngressTimestamp,
                BigDecimal lastPrice,
                Integer lastTradedQuantity,
                Long cumulativeVolume,
                BigDecimal averagePrice,
                Long openInterest,
                Long oiDayHigh,
                Long oiDayLow,
                Integer totalBuyQuantity,
                Integer totalSellQuantity,
                List<DepthLevel> bidLevels,
                List<DepthLevel> askLevels,
                SourceTickType sourceTickType
        ) {
            this(eventId, instrumentToken, exchangeTimestamp, systemIngressTimestamp, lastPrice,
                    lastTradedQuantity, cumulativeVolume, averagePrice, openInterest, oiDayHigh,
                    oiDayLow, totalBuyQuantity, totalSellQuantity, bidLevels, askLevels,
                    sourceTickType, exchangeTimestamp != null
                            ? MarketTimestampSource.EXCHANGE_WIRE
                            : MarketTimestampSource.INGRESS_FALLBACK);
        }

        public Instant effectiveEventTimestamp() {
            return timestampSource == MarketTimestampSource.EXCHANGE_WIRE
                    || timestampSource == MarketTimestampSource.EVENT_TIME
                    ? exchangeTimestamp
                    : systemIngressTimestamp;
        }
    }

    public InstrumentQuoteState {
        Objects.requireNonNull(instrumentIdentity, "instrumentIdentity cannot be null");
        Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
        Objects.requireNonNull(ingressTimestamp, "ingressTimestamp cannot be null");
        Objects.requireNonNull(lastValidObservationTimestamp, "lastValidObservationTimestamp cannot be null");
        Objects.requireNonNull(tradingSessionDate, "tradingSessionDate cannot be null");
        Objects.requireNonNull(sourceTickType, "sourceTickType cannot be null");
        Objects.requireNonNull(quoteQualityStatus, "quoteQualityStatus cannot be null");

        bidLevels = bidLevels != null ? List.copyOf(bidLevels) : null;
        askLevels = askLevels != null ? List.copyOf(askLevels) : null;
        qualityFlags = qualityFlags != null ? Set.copyOf(qualityFlags) : Set.of();
        timestampSource = timestampSource != null
                ? timestampSource
                : MarketTimestampSource.MISSING;
        if ((timestampSource == MarketTimestampSource.EXCHANGE_WIRE
                || timestampSource == MarketTimestampSource.EVENT_TIME)
                && exchangeTimestamp == null) {
            throw new IllegalArgumentException(timestampSource + " requires an exchange/event timestamp");
        }
    }

    public Instant effectiveMarketTimestamp() {
        return timestampSource == MarketTimestampSource.EXCHANGE_WIRE
                || timestampSource == MarketTimestampSource.EVENT_TIME
                ? exchangeTimestamp
                : ingressTimestamp;
    }

    public boolean hasOrderBookDepth() {
        return bidLevels != null && !bidLevels.isEmpty() && askLevels != null && !askLevels.isEmpty();
    }

    public BigDecimal bestBidPrice() {
        if (bidLevels == null || bidLevels.isEmpty()) {
            return null;
        }
        DepthLevel best = bidLevels.getFirst();
        return best.isPopulated() ? best.price() : null;
    }

    public Integer bestBidQuantity() {
        if (bidLevels == null || bidLevels.isEmpty()) {
            return null;
        }
        DepthLevel best = bidLevels.getFirst();
        return best.isPopulated() ? best.quantity() : null;
    }

    public BigDecimal bestAskPrice() {
        if (askLevels == null || askLevels.isEmpty()) {
            return null;
        }
        DepthLevel best = askLevels.getFirst();
        return best.isPopulated() ? best.price() : null;
    }

    public Integer bestAskQuantity() {
        if (askLevels == null || askLevels.isEmpty()) {
            return null;
        }
        DepthLevel best = askLevels.getFirst();
        return best.isPopulated() ? best.quantity() : null;
    }

    public boolean hasValidTwoSidedBestQuote() {
        BigDecimal bid = bestBidPrice();
        BigDecimal ask = bestAskPrice();
        return bid != null && ask != null
                && bid.compareTo(BigDecimal.ZERO) > 0
                && ask.compareTo(BigDecimal.ZERO) > 0
                && ask.compareTo(bid) >= 0;
    }

    public BigDecimal midPrice() {
        if (!hasValidTwoSidedBestQuote()) {
            return null;
        }
        return bestBidPrice().add(bestAskPrice()).divide(TWO, 4, RoundingMode.HALF_UP);
    }

    public boolean isFreshAt(Instant evaluationTime, Duration maxAllowedAge) {
        if (evaluationTime == null || maxAllowedAge == null) {
            return false;
        }
        Instant obsTime = effectiveMarketTimestamp();
        Duration age = Duration.between(obsTime, evaluationTime);
        return !age.isNegative() && age.compareTo(maxAllowedAge) <= 0;
    }

    public boolean isDepthFreshAt(Instant evaluationTime, Duration maxAllowedDepthAge) {
        if (!hasOrderBookDepth() || lastValidDepthTimestamp == null || evaluationTime == null || maxAllowedDepthAge == null) {
            return false;
        }
        Duration age = Duration.between(lastValidDepthTimestamp, evaluationTime);
        return !age.isNegative() && age.compareTo(maxAllowedDepthAge) <= 0;
    }
}