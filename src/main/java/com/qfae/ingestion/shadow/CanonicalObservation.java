package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/** Internal v1 observation. Source facts and S2 eligibility are independent. */
public record CanonicalObservation(
        int version, UUID id, Source source, Binding instrument, Clocks clocks, Quality quality, Body body
) {
    public record Source(String topic, int partition, long offset, String key, UUID eventId,
                         String eventType, int schemaVersion, long instrumentToken, String instanceId,
                         String traceId, Long producerEpochNanos) {}

    public record Binding(UUID canonicalId, UUID underlyingId, String provider, long providerToken,
                          String exchange, String segment, String symbol, Product product, LocalDate expiry,
                          BigDecimal strike, Side side, BigDecimal tickSize, Integer lotSize, String specVersion) {}

    public enum Product { SPOT, FUTURE, OPTION }
    public enum Side { CE, PE }
    public enum TimestampSource { EXCHANGE_WIRE, LAST_TRADED_FALLBACK, INGRESS_FALLBACK, CLAMPED_SKEW, MISSING }

    public record Clocks(Instant marketAt, Instant exchangeAt, Instant lastTradeAt, Instant providerAt,
                         Instant upstreamReceivedAt, Instant upstreamPublishedAt, Instant kafkaAt,
                         Instant receivedAt, Instant processedAt, Instant knownAt, TimestampSource source) {}

    public record Quality(boolean eligible, Reason reason, boolean historicallyKnown, String referenceGeneration,
                          boolean partial, Instant effectiveExpiry) {
        public Quality(boolean eligible, Reason reason, boolean historicallyKnown, String referenceGeneration,
                       boolean partial) {
            this(eligible, reason, historicallyKnown, referenceGeneration, partial, null);
        }
    }

    public enum Reason {
        ACCEPTED, MALFORMED, UNSUPPORTED, SCHEMA_VERSION, AMBIGUOUS_IDENTITY, MISSING_REFERENCE,
        IDENTITY_CONFLICT, OUTSIDE_SESSION, EXPIRED, CLOCK_UNVERIFIED, FUTURE_TIMESTAMP, BAR_NOT_ELIGIBLE,
        INVALID_MARKET_VALUE,
        DUPLICATE, CONFLICTING_EVENT, STALE_CORRECTION, CONFLICTING_CORRECTION, UNVERIFIED_CORRECTION_PREDECESSOR,
        DEFERRED_CORRECTION, CORRECTION_BUFFER_FULL, OUTSIDE_RETENTION,
        OUTSIDE_QUOTE_HISTORY, RETAINED_WITH_EVICTION, STALE_INPUT, EXCESSIVE_SKEW, INCOMPATIBLE_CLOCKS, RESOURCE_LIMIT
    }

    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = Quote.class, name = "quote"),
        @JsonSubTypes.Type(value = Candle.class, name = "candle"),
        @JsonSubTypes.Type(value = Correction.class, name = "correction")
    })
    public sealed interface Body permits Quote, Candle, Correction {}

    public record Level(BigDecimal price, int quantity, int orderCount) {}
    public record Depth(List<Level> bids, List<Level> asks) {
        public Depth {
            bids = List.copyOf(bids);
            asks = List.copyOf(asks);
        }
    }
    public record Quote(BigDecimal lastPrice, Integer lastTradedQuantity, Long totalVolume, BigDecimal averagePrice,
                        Long openInterest, Long oiDayHigh, Long oiDayLow, Depth marketDepth,
                        Integer totalBuyQuantity, Integer totalSellQuantity) implements Body {}
    public record Candle(Instant bucketStartTime, Instant bucketEndTime, String timeFrame, BigDecimal open,
                         BigDecimal high, BigDecimal low, BigDecimal close, long volume, Long openInterest,
                         int tickCount, boolean isClosed, boolean isSynthetic, Instant generatedAt) implements Body {
        public static long nominalSeconds(String timeFrame) {
            return switch (timeFrame) {
                case "ONE_MINUTE" -> 60;
                case "THREE_MINUTE" -> 180;
                case "FIVE_MINUTE" -> 300;
                case "TEN_MINUTE" -> 600;
                case "FIFTEEN_MINUTE" -> 900;
                case "THIRTY_MINUTE" -> 1800;
                case "ONE_HOUR" -> 3600;
                case "ONE_DAY" -> 86400;
                default -> 0;
            };
        }
    }
    public record Correction(UUID correctionId, int correctionSequence, Instant appliedAt, String reason,
                             Candle originalCandle, Candle correctedCandle) implements Body {}
}
