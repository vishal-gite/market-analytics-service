package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.DepthLevelPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.NormalizedTickPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.OrderBookDepthPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamTimestampSource;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Deserializes and validates the NormalizedTick payload from Service 1's MarketEventEnvelope.
 * Strictly preserves null semantics for unavailable fields (OI, volume, depth) and unpacks 5-level OrderBookDepth.
 */
@Component
public class NormalizedTickDeserializer {

    public record TickDeserializationOutcome(
            boolean valid,
            NormalizedTickPayload payload,
            String errorMessage
    ) {
        public static TickDeserializationOutcome ok(NormalizedTickPayload payload) {
            return new TickDeserializationOutcome(true, payload, null);
        }

        public static TickDeserializationOutcome invalid(String error) {
            return new TickDeserializationOutcome(false, null, error);
        }
    }

    public TickDeserializationOutcome deserialize(JsonNode payloadNode, long envelopeInstrumentToken) {
        if (payloadNode == null || payloadNode.isNull() || !payloadNode.isObject()) {
            return TickDeserializationOutcome.invalid("Tick payload node is null or not a JSON object");
        }

        try {
            long token = extractLongOrDefault(payloadNode, "instrumentToken", envelopeInstrumentToken);
            if (token <= 0L) {
                return TickDeserializationOutcome.invalid("Invalid non-positive instrumentToken in tick payload: " + token);
            }
            if (envelopeInstrumentToken > 0L && token != envelopeInstrumentToken) {
                return TickDeserializationOutcome.invalid(
                        "Envelope instrumentToken (" + envelopeInstrumentToken + ") does not match payload instrumentToken (" + token + ")"
                );
            }

            BigDecimal lastPrice = extractNullableBigDecimal(payloadNode, "lastPrice");
            if (lastPrice == null || lastPrice.compareTo(BigDecimal.ZERO) < 0) {
                return TickDeserializationOutcome.invalid("Missing or negative lastPrice in tick payload for token=" + token);
            }

            Instant ingressTimestamp = extractNullableInstant(payloadNode, "systemIngressTimestamp");
            Instant exchangeTimestamp = extractNullableInstant(payloadNode, "exchangeTimestamp");
            if (ingressTimestamp == null) {
                return TickDeserializationOutcome.invalid("Missing systemIngressTimestamp in normalized tick payload");
            }

            String rawTsSource = extractNullableText(payloadNode, "timestampSource");
            UpstreamTimestampSource tsSource = rawTsSource != null
                    ? UpstreamTimestampSource.fromString(rawTsSource)
                    : UpstreamTimestampSource.MISSING;
            if (tsSource == UpstreamTimestampSource.EXCHANGE_WIRE && exchangeTimestamp == null) {
                return TickDeserializationOutcome.invalid(
                        "timestampSource is EXCHANGE_WIRE but exchangeTimestamp is missing"
                );
            }

            // Strictly nullable numerical fields: missing or JSON null stays Java null, NEVER 0
            Integer lastTradedQuantity = extractNullableInteger(payloadNode, "lastTradedQuantity");
            Long totalVolume = extractNullableLong(payloadNode, "totalVolume");
            BigDecimal averagePrice = extractNullableBigDecimal(payloadNode, "averagePrice");
            Long openInterest = extractNullableLong(payloadNode, "openInterest");
            Long oiDayHigh = extractNullableLong(payloadNode, "oiDayHigh");
            Long oiDayLow = extractNullableLong(payloadNode, "oiDayLow");
            Integer totalBuyQuantity = extractNullableInteger(payloadNode, "totalBuyQuantity");
            Integer totalSellQuantity = extractNullableInteger(payloadNode, "totalSellQuantity");

            // Validate non-negativity when present
            if (totalVolume != null && totalVolume < 0L) {
                return TickDeserializationOutcome.invalid("Negative totalVolume in tick payload: " + totalVolume);
            }
            if (openInterest != null && openInterest < 0L) {
                return TickDeserializationOutcome.invalid("Negative openInterest in tick payload: " + openInterest);
            }

            OrderBookDepthPayload depthPayload = parseOrderBookDepth(payloadNode.get("marketDepth"));

            NormalizedTickPayload tick = new NormalizedTickPayload(
                    token,
                    ingressTimestamp,
                    lastPrice,
                    lastTradedQuantity,
                    totalVolume,
                    averagePrice,
                    openInterest,
                    oiDayHigh,
                    oiDayLow,
                    exchangeTimestamp,
                    tsSource,
                    depthPayload,
                    totalBuyQuantity,
                    totalSellQuantity
            );

            return TickDeserializationOutcome.ok(tick);

        } catch (Exception e) {
            return TickDeserializationOutcome.invalid("Failed parsing NormalizedTick payload: " + e.getMessage());
        }
    }

    private OrderBookDepthPayload parseOrderBookDepth(JsonNode depthNode) {
        if (depthNode == null || depthNode.isNull() || !depthNode.isObject()) {
            return null;
        }
        JsonNode bidsNode = depthNode.get("bids");
        JsonNode asksNode = depthNode.get("asks");
        if (bidsNode == null || !bidsNode.isArray() || asksNode == null || !asksNode.isArray()) {
            return null;
        }

        List<DepthLevelPayload> bids = parseDepthSide(bidsNode);
        List<DepthLevelPayload> asks = parseDepthSide(asksNode);
        if (bids.isEmpty() && asks.isEmpty()) {
            return null;
        }
        return new OrderBookDepthPayload(bids, asks);
    }

    private List<DepthLevelPayload> parseDepthSide(JsonNode arrayNode) {
        int limit = Math.min(5, arrayNode.size());
        List<DepthLevelPayload> levels = new ArrayList<>(limit);
        for (int i = 0; i < limit; i++) {
            JsonNode item = arrayNode.get(i);
            if (item == null || item.isNull()) {
                levels.add(new DepthLevelPayload(0, BigDecimal.ZERO, 0));
                continue;
            }
            int qty = item.path("quantity").asInt(0);
            BigDecimal price = extractNullableBigDecimal(item, "price");
            int orders = item.path("orderCount").asInt(0);
            levels.add(new DepthLevelPayload(
                    Math.max(0, qty),
                    price != null && price.compareTo(BigDecimal.ZERO) >= 0 ? price : BigDecimal.ZERO,
                    Math.max(0, orders)
            ));
        }
        return levels;
    }

    static long extractLongOrDefault(JsonNode node, String field, long defaultVal) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return defaultVal;
        }
        return child.asLong(defaultVal);
    }

    static Integer extractNullableInteger(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isNumber()) {
            return child.intValue();
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : Integer.parseInt(text.trim());
    }

    static Long extractNullableLong(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isNumber()) {
            return child.longValue();
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : Long.parseLong(text.trim());
    }

    static BigDecimal extractNullableBigDecimal(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isNumber()) {
            return child.decimalValue();
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : new BigDecimal(text.trim());
    }

    static String extractNullableText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        String text = child.asText();
        return (text == null || text.isBlank()) ? null : text.trim();
    }

    static Instant extractNullableInstant(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        if (child.isTextual()) {
            String text = child.asText().trim();
            if (text.isEmpty()) {
                return null;
            }
            return Instant.parse(text);
        }
        if (child.isNumber()) {
            // Jackson JavaTimeModule can serialize Instant as epoch seconds (decimal) or epoch millis
            double val = child.doubleValue();
            if (val > 1e11) {
                return Instant.ofEpochMilli(child.longValue());
            }
            long seconds = (long) val;
            long nanos = Math.round((val - seconds) * 1_000_000_000L);
            return Instant.ofEpochSecond(seconds, nanos);
        }
        return null;
    }
}