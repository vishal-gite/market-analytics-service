package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Deserializes and validates Service 1's CandleBar payload from a MarketEventEnvelope.
 * Preserves timeframe ('1m', '5m', '15m'), isClosed, and isSynthetic flags.
 */
@Component
public class CandleBarDeserializer {

    public record CandleDeserializationOutcome(
            boolean valid,
            CandleBarPayload payload,
            String errorMessage
    ) {
        public static CandleDeserializationOutcome ok(CandleBarPayload payload) {
            return new CandleDeserializationOutcome(true, payload, null);
        }

        public static CandleDeserializationOutcome invalid(String error) {
            return new CandleDeserializationOutcome(false, null, error);
        }
    }

    public CandleDeserializationOutcome deserialize(
            JsonNode payloadNode,
            long envelopeInstrumentToken,
            String defaultTimeframeCode
    ) {
        if (payloadNode == null || payloadNode.isNull() || !payloadNode.isObject()) {
            return CandleDeserializationOutcome.invalid("Candle payload node is null or not a JSON object");
        }

        try {
            long token = NormalizedTickDeserializer.extractLongOrDefault(
                    payloadNode, "instrumentToken", envelopeInstrumentToken
            );
            if (token <= 0L) {
                return CandleDeserializationOutcome.invalid("Invalid non-positive instrumentToken in candle payload: " + token);
            }
            if (envelopeInstrumentToken > 0L && token != envelopeInstrumentToken) {
                return CandleDeserializationOutcome.invalid(
                        "Envelope instrumentToken (" + envelopeInstrumentToken + ") does not match candle instrumentToken (" + token + ")"
                );
            }

            Instant bucketStart = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "bucketStartTime");
            Instant bucketEnd = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "bucketEndTime");
            if (bucketStart == null || bucketEnd == null || !bucketEnd.isAfter(bucketStart)) {
                return CandleDeserializationOutcome.invalid(
                        "Invalid candle bucket timestamps: start=" + bucketStart + ", end=" + bucketEnd
                );
            }

            String rawTf = NormalizedTickDeserializer.extractNullableText(payloadNode, "timeFrame");
            if (rawTf == null) {
                rawTf = NormalizedTickDeserializer.extractNullableText(payloadNode, "timeframe");
            }
            String normalizedTfCode = normalizeTimeFrameCode(rawTf, defaultTimeframeCode);

            BigDecimal open = NormalizedTickDeserializer.extractNullableBigDecimal(payloadNode, "open");
            BigDecimal high = NormalizedTickDeserializer.extractNullableBigDecimal(payloadNode, "high");
            BigDecimal low = NormalizedTickDeserializer.extractNullableBigDecimal(payloadNode, "low");
            BigDecimal close = NormalizedTickDeserializer.extractNullableBigDecimal(payloadNode, "close");

            if (open == null || high == null || low == null || close == null) {
                return CandleDeserializationOutcome.invalid("Missing OHLC price fields in candle payload for token=" + token);
            }
            if (open.compareTo(BigDecimal.ZERO) <= 0
                    || high.compareTo(BigDecimal.ZERO) <= 0
                    || low.compareTo(BigDecimal.ZERO) <= 0
                    || close.compareTo(BigDecimal.ZERO) <= 0) {
                return CandleDeserializationOutcome.invalid("Non-positive OHLC prices in candle payload for token=" + token);
            }
            if (high.compareTo(low) < 0 || high.compareTo(open) < 0 || high.compareTo(close) < 0
                    || low.compareTo(open) > 0 || low.compareTo(close) > 0) {
                return CandleDeserializationOutcome.invalid(
                        String.format("OHLC invariant violated [O=%s, H=%s, L=%s, C=%s] for token=%d",
                                open, high, low, close, token)
                );
            }

            long volume = NormalizedTickDeserializer.extractLongOrDefault(payloadNode, "volume", 0L);
            Long openInterest = NormalizedTickDeserializer.extractNullableLong(payloadNode, "openInterest");
            if (openInterest != null && openInterest < 0L) {
                return CandleDeserializationOutcome.invalid("Negative openInterest in candle payload: " + openInterest);
            }
            int tickCount = (int) NormalizedTickDeserializer.extractLongOrDefault(payloadNode, "tickCount", 0L);

            boolean isClosed = readBooleanField(payloadNode, "isClosed", "closed", true);
            boolean isSynthetic = readBooleanField(payloadNode, "isSynthetic", "synthetic", (tickCount == 0));

            Instant generatedAt = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "generatedAt");
            if (generatedAt == null) {
                generatedAt = bucketEnd;
            }

            CandleBarPayload candle = new CandleBarPayload(
                    token,
                    bucketStart,
                    bucketEnd,
                    normalizedTfCode,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    openInterest,
                    tickCount,
                    isClosed,
                    isSynthetic,
                    generatedAt
            );

            return CandleDeserializationOutcome.ok(candle);

        } catch (Exception e) {
            return CandleDeserializationOutcome.invalid("Failed parsing CandleBar payload: " + e.getMessage());
        }
    }

    private boolean readBooleanField(JsonNode node, String primaryName, String secondaryName, boolean defaultVal) {
        JsonNode child = node.get(primaryName);
        if (child != null && !child.isNull()) {
            return child.asBoolean(defaultVal);
        }
        JsonNode alt = node.get(secondaryName);
        if (alt != null && !alt.isNull()) {
            return alt.asBoolean(defaultVal);
        }
        return defaultVal;
    }

    public static String normalizeTimeFrameCode(String rawTimeframe, String fallbackCode) {
        String candidate = (rawTimeframe != null && !rawTimeframe.isBlank())
                ? rawTimeframe.trim().toUpperCase()
                : (fallbackCode != null ? fallbackCode.trim().toUpperCase() : "1M");
        return switch (candidate) {
            case "ONE_MINUTE", "1M", "1MIN" -> "1m";
            case "FIVE_MINUTE", "5M", "5MIN" -> "5m";
            case "FIFTEEN_MINUTE", "15M", "15MIN" -> "15m";
            case "THIRTY_MINUTE", "30M", "30MIN" -> "30m";
            case "ONE_HOUR", "60M", "1H" -> "60m";
            case "ONE_DAY", "1D", "D" -> "1d";
            default -> candidate.toLowerCase();
        };
    }
}