package com.marketanalytics.ingestion.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Self-contained representation of an incoming Kafka market event from Service 1.
 * Decouples Service 2 from Service 1's internal Java classes while strictly matching its wire schema.
 */
public record IncomingMarketEvent(
        EnvelopeMetadata metadata,
        String sourceTopic,
        int sourcePartition,
        long sourceOffset,
        String partitionKey,
        Instant consumerReceivedAt,
        JsonNode rawPayloadNode,
        NormalizedTickPayload tickPayload,
        CandleBarPayload candlePayload,
        CandleCorrectionPayload candleCorrectionPayload,
        SystemStatePayload systemPayload
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum UpstreamEventType {
        TICK_NORMALIZED,
        CANDLE_ONE_MINUTE,
        CANDLE_FIVE_MINUTE,
        CANDLE_FIFTEEN_MINUTE,
        CANDLE_HIGHER_TIMEFRAME,
        CANDLE_CORRECTED,
        SYSTEM_MARKET_STATE,
        QUALITY_QUARANTINE,
        UNKNOWN;

        public static UpstreamEventType fromString(String value) {
            if (value == null || value.isBlank()) {
                return UNKNOWN;
            }
            for (UpstreamEventType type : values()) {
                if (type.name().equalsIgnoreCase(value.trim())) {
                    return type;
                }
            }
            return UNKNOWN;
        }

        public boolean isCandleEvent() {
            return this == CANDLE_ONE_MINUTE
                    || this == CANDLE_FIVE_MINUTE
                    || this == CANDLE_FIFTEEN_MINUTE
                    || this == CANDLE_HIGHER_TIMEFRAME;
        }
    }

    public enum UpstreamTimestampSource {
        EXCHANGE_WIRE,
        INGRESS_FALLBACK,
        CLAMPED_SKEW,
        MISSING;

        public static UpstreamTimestampSource fromString(String value) {
            if (value == null || value.isBlank()) {
                return MISSING;
            }
            for (UpstreamTimestampSource src : values()) {
                if (src.name().equalsIgnoreCase(value.trim())) {
                    return src;
                }
            }
            return MISSING;
        }
    }

    /**
     * Matches Service 1's EventMetadata structure.
     * Note: metadata.publishedAt (timestamp) is publication time; payload.exchangeTimestamp is actual market time.
     */
    public record EnvelopeMetadata(
            UUID eventId,
            UpstreamEventType eventType,
            String rawEventType,
            int schemaVersion,
            long instrumentToken,
            String traceId,
            String publisherInstanceId,
            Instant publishedAt
    ) implements Serializable {
        public EnvelopeMetadata {
            Objects.requireNonNull(eventType, "eventType cannot be null");
        }
    }

    public record DepthLevelPayload(
            int quantity,
            BigDecimal price,
            int orderCount
    ) implements Serializable {
        public DepthLevelPayload {
            Objects.requireNonNull(price, "price cannot be null");
        }
    }

    public record OrderBookDepthPayload(
            List<DepthLevelPayload> bids,
            List<DepthLevelPayload> asks
    ) implements Serializable {
        public OrderBookDepthPayload {
            bids = bids != null ? List.copyOf(bids) : List.of();
            asks = asks != null ? List.copyOf(asks) : List.of();
        }

        public boolean hasLevels() {
            return !bids.isEmpty() && !asks.isEmpty();
        }
    }

    /**
     * Exact match for Service 1's 14-field NormalizedTick record.
     * Preserves nullable Integer/Long fields (lastTradedQuantity, totalVolume, openInterest, etc.)
     * so unavailable values remain null rather than coerced to zero.
     */
    public record NormalizedTickPayload(
            long instrumentToken,
            Instant systemIngressTimestamp,
            BigDecimal lastPrice,
            Integer lastTradedQuantity,
            Long totalVolume,
            BigDecimal averagePrice,
            Long openInterest,
            Long oiDayHigh,
            Long oiDayLow,
            Instant exchangeTimestamp,
            UpstreamTimestampSource timestampSource,
            OrderBookDepthPayload marketDepth,
            Integer totalBuyQuantity,
            Integer totalSellQuantity
    ) implements Serializable {
        public NormalizedTickPayload {
            Objects.requireNonNull(systemIngressTimestamp, "systemIngressTimestamp cannot be null");
            Objects.requireNonNull(lastPrice, "lastPrice cannot be null");
            Objects.requireNonNull(timestampSource, "timestampSource cannot be null");
            if (timestampSource == UpstreamTimestampSource.EXCHANGE_WIRE && exchangeTimestamp == null) {
                throw new IllegalArgumentException("EXCHANGE_WIRE requires exchangeTimestamp");
            }
        }

        public Instant effectiveMarketEventTimestamp() {
            return timestampSource == UpstreamTimestampSource.EXCHANGE_WIRE
                    ? exchangeTimestamp
                    : systemIngressTimestamp;
        }
    }

    /**
     * Exact match for Service 1's CandleBar record.
     */
    public record CandleBarPayload(
            long instrumentToken,
            Instant bucketStartTime,
            Instant bucketEndTime,
            String timeFrameCode,
            BigDecimal open,
            BigDecimal high,
            BigDecimal low,
            BigDecimal close,
            long volume,
            Long openInterest,
            int tickCount,
            boolean isClosed,
            boolean isSynthetic,
            Instant generatedAt
    ) implements Serializable {
        public CandleBarPayload {
            Objects.requireNonNull(bucketStartTime, "bucketStartTime cannot be null");
            Objects.requireNonNull(bucketEndTime, "bucketEndTime cannot be null");
            Objects.requireNonNull(timeFrameCode, "timeFrameCode cannot be null");
            Objects.requireNonNull(open, "open cannot be null");
            Objects.requireNonNull(high, "high cannot be null");
            Objects.requireNonNull(low, "low cannot be null");
            Objects.requireNonNull(close, "close cannot be null");
        }
    }

    /**
     * Exact match for Service 1's CandleCorrectionRecord (G2/X2): a late-arriving tick
     * retroactively corrected an already-closed candle. Carries both the stale and the
     * corrected OHLCV snapshots plus a stable correctionId for downstream idempotency
     * and reconciliation.
     */
    public record CandleCorrectionPayload(
            UUID correctionId,
            long instrumentToken,
            Instant bucketStartTime,
            String timeFrameCode,
            CandleBarPayload originalCandle,
            CandleBarPayload correctedCandle,
            String reason,
            Instant appliedAt
    ) implements Serializable {
        public CandleCorrectionPayload {
            Objects.requireNonNull(correctionId, "correctionId cannot be null");
            Objects.requireNonNull(bucketStartTime, "bucketStartTime cannot be null");
            Objects.requireNonNull(timeFrameCode, "timeFrameCode cannot be null");
            Objects.requireNonNull(originalCandle, "originalCandle cannot be null");
            Objects.requireNonNull(correctedCandle, "correctedCandle cannot be null");
        }
    }

    public record SystemStatePayload(
            String eventName,
            String stateStatus,
            UUID activeMasterVersionId,
            Instant eventTimestamp,
            String details
    ) implements Serializable {}

    public IncomingMarketEvent {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(sourceTopic, "sourceTopic cannot be null");
        Objects.requireNonNull(consumerReceivedAt, "consumerReceivedAt cannot be null");
    }

    public UUID eventId() {
        return metadata.eventId();
    }

    public long instrumentToken() {
        return metadata.instrumentToken();
    }

    public UpstreamEventType eventType() {
        return metadata.eventType();
    }
}