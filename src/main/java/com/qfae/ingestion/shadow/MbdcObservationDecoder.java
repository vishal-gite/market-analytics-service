package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

final class MbdcObservationDecoder {
    record Input(String topic, int partition, long offset, String key, long kafkaMillis) {}
    record Disposition(int version, String topic, int partition, long offset, UUID eventId, Integer sourceSchema,
                       Reason reason, boolean replayAfterReferenceRepair, String payloadHash, String referenceGeneration) {}
    record Result(CanonicalObservation observation, Disposition disposition) {}

    private static final Map<String, String> TYPES = Map.of(
            "marketdata.ticks.normalized", "TICK_NORMALIZED",
            "marketdata.candles.1m", "CANDLE_ONE_MINUTE",
            "marketdata.candles.5m", "CANDLE_FIVE_MINUTE",
            "marketdata.candles.15m", "CANDLE_FIFTEEN_MINUTE",
            "marketdata.candles.corrected", "CANDLE_CORRECTED",
            "marketdata.candles.htf", "CANDLE_HIGHER_TIMEFRAME"
    );
    private static final Map<String, String> FRAMES = Map.of(
            "CANDLE_ONE_MINUTE", "ONE_MINUTE", "CANDLE_FIVE_MINUTE", "FIVE_MINUTE",
            "CANDLE_FIFTEEN_MINUTE", "FIFTEEN_MINUTE", "CANDLE_HIGHER_TIMEFRAME", "ONE_DAY"
    );
    private final ObjectMapper json;
    private final ReferenceSnapshot references;

    MbdcObservationDecoder(ObjectMapper json, ReferenceSnapshot references) {
        this.json = json;
        this.references = references;
    }

    static boolean isObservationTopic(String topic) {
        return TYPES.containsKey(topic);
    }

    Result decode(Input input, byte[] value, Instant receivedAt) {
        UUID eventId = null;
        Integer schema = null;
        try {
            String expected = TYPES.get(input.topic());
            if (expected == null) {
                return reject(input, value, null, null, Reason.UNSUPPORTED);
            }
            if (value != null && value.length > 65_536) {
                return reject(input, value, null, null, Reason.RESOURCE_LIMIT);
            }
            require(value != null);
            JsonNode root = json.readTree(value);
            require(root != null && root.isObject());
            JsonNode metadata = root.path("metadata");
            JsonNode payload = root.path("payload");
            require(metadata.isObject() && payload.isObject());
            eventId = uuid(requiredText(metadata, "eventId"));
            schema = integer(metadata, "schemaVersion", true);
            if (schema != 1) {
                return reject(input, value, eventId, schema, Reason.SCHEMA_VERSION);
            }
            require(expected.equals(requiredText(metadata, "eventType")));
            long token = number(metadata, "instrumentToken", true);
            require(token > 0 && token == number(payload, "instrumentToken", true));
            UUID canonical = optionalUuid(text(metadata, "canonicalInstrumentId"));
            String provider = null;
            String key = input.key();
            if (key != null && key.equals("kite:" + token)) {
                // The sole verified fallback key in frozen MBDC's PartitionKeyResolver.
                provider = "kite";
            } else if (key != null && canonical != null && canonical.equals(uuid(key))) {
                // An upstream UUID key conveys instrument identity, not provider provenance.
            } else {
                return reject(input, value, eventId, schema, Reason.IDENTITY_CONFLICT);
            }
            Body body;
            Instant effectiveAt;
            Instant marketAt;
            Instant exchangeAt = null;
            Instant lastTrade = null;
            Instant upstreamReceipt = null;
            TimestampSource clockSource = TimestampSource.MISSING;
            if (expected.equals("TICK_NORMALIZED")) {
                body = quote(payload);
                upstreamReceipt = requiredTime(payload, "systemIngressTimestamp");
                exchangeAt = time(payload, "exchangeTimestamp");
                lastTrade = time(payload, "lastTradedTimestamp");
                clockSource = TimestampSource.valueOf(requiredText(payload, "timestampSource"));
                marketAt = switch (clockSource) {
                    case EXCHANGE_WIRE, LAST_TRADED_FALLBACK -> exchangeAt;
                    case CLAMPED_SKEW, INGRESS_FALLBACK, MISSING -> null;
                };
                require(clockSource != TimestampSource.EXCHANGE_WIRE || exchangeAt != null);
                require(clockSource != TimestampSource.LAST_TRADED_FALLBACK
                        || exchangeAt != null && exchangeAt.equals(lastTrade));
                // Receipt can bound identity lookup for audit, but cannot make this quote market-time eligible.
                effectiveAt = marketAt == null ? upstreamReceipt : marketAt;
            } else if (expected.equals("CANDLE_CORRECTED")) {
                var original = candle(payload.path("originalCandle"), token);
                var corrected = candle(payload.path("correctedCandle"), token);
                require(original.bucketStartTime().equals(corrected.bucketStartTime())
                        && original.bucketEndTime().equals(corrected.bucketEndTime())
                        && original.timeFrame().equals(corrected.timeFrame())
                        && corrected.bucketStartTime().equals(requiredTime(payload, "bucketStartTime"))
                        && corrected.timeFrame().equals(requiredText(payload, "timeFrame")));
                int sequence = integer(payload, "correctionSequence", true);
                require(sequence > 0);
                Instant applied = requiredTime(payload, "appliedAt");
                require(!applied.isBefore(corrected.bucketEndTime()));
                body = new Correction(uuid(requiredText(payload, "correctionId")), sequence, applied,
                        requiredText(payload, "reason"), original, corrected);
                effectiveAt = corrected.bucketStartTime();
                marketAt = corrected.bucketEndTime();
            } else {
                var bar = candle(payload, token);
                require(FRAMES.get(expected).equals(bar.timeFrame()));
                body = bar;
                effectiveAt = bar.bucketStartTime();
                marketAt = bar.bucketEndTime();
            }
            Instant publishedAt = requiredTime(metadata, "timestamp");
            Instant kafkaAt = input.kafkaMillis() < 0 ? null : Instant.ofEpochMilli(input.kafkaMillis());
            Instant futureLimit = receivedAt.plusSeconds(2);
            if (future(marketAt, futureLimit) || future(exchangeAt, futureLimit) || future(lastTrade, futureLimit)
                    || future(upstreamReceipt, futureLimit) || future(publishedAt, futureLimit)
                    || future(kafkaAt, futureLimit)
                    || body instanceof Correction correction && future(correction.appliedAt(), futureLimit)) {
                return reject(input, value, eventId, schema, Reason.FUTURE_TIMESTAMP);
            }
            // This is local knowledge, not proof of original venue or historical availability.
            Candle bar = body instanceof Correction c ? c.correctedCandle() : body instanceof Candle c ? c : null;
            Instant through = bar == null ? effectiveAt : bar.bucketEndTime().minusNanos(1);
            var resolved = references.resolve(canonical, provider, token, effectiveAt, through, receivedAt);
            if (resolved.binding() == null) {
                return reject(input, value, eventId, schema, resolved.reason());
            }
            if (bar != null && !validCandleClock(bar, publishedAt, receivedAt)) {
                return reject(input, value, eventId, schema, Reason.MALFORMED);
            }
            if (body instanceof Correction correction
                    && (!validCandleClock(correction.originalCandle(), publishedAt, receivedAt)
                        || correction.originalCandle().generatedAt()
                            .isAfter(correction.correctedCandle().generatedAt().plusSeconds(2))
                        || correction.appliedAt().isAfter(publishedAt.plusSeconds(2))
                        || correction.correctedCandle().generatedAt().isAfter(correction.appliedAt().plusSeconds(2)))) {
                return reject(input, value, eventId, schema, Reason.MALFORMED);
            }
            Reason policy = resolved.reason();
            if (policy == Reason.ACCEPTED && bar != null && !validCandleDuration(bar, resolved.binding(), receivedAt)) {
                policy = Reason.BAR_NOT_ELIGIBLE;
            }
            if (policy == Reason.ACCEPTED && body instanceof Quote && clockSource != TimestampSource.EXCHANGE_WIRE) {
                policy = Reason.CLOCK_UNVERIFIED;
            }
            if (policy == Reason.ACCEPTED && body instanceof Quote q && q.lastPrice().signum() == 0) {
                policy = Reason.INVALID_MARKET_VALUE;
            }
            if (policy == Reason.ACCEPTED && bar != null && (!bar.isClosed() || bar.isSynthetic())) {
                policy = Reason.BAR_NOT_ELIGIBLE;
            }
            var source = new Source(input.topic(), input.partition(), input.offset(), input.key(), eventId, expected,
                    schema, token, text(metadata, "sourceInstanceId"), text(metadata, "traceId"),
                    number(metadata, "producerEpochNanos", false));
            var clocks = new Clocks(marketAt, exchangeAt, lastTrade, null, upstreamReceipt, publishedAt, kafkaAt,
                    receivedAt, receivedAt, receivedAt, clockSource);
            UUID id = UUID.nameUUIDFromBytes((resolved.binding().canonicalId() + "/" + expected + "/" + eventId)
                    .getBytes(StandardCharsets.UTF_8));
            boolean partial = body instanceof Quote q && (q.marketDepth() == null || q.openInterest() == null);
            return new Result(new CanonicalObservation(1, id, source, resolved.binding(), clocks,
                    new Quality(policy == Reason.ACCEPTED, policy, false, references.generation(), partial, resolved.expiresAt()), body), null);
        } catch (java.io.IOException | DateTimeParseException | IllegalArgumentException | ArithmeticException e) {
            return reject(input, value, eventId, schema, Reason.MALFORMED);
        }
    }

    List<CanonicalObservation> recover(CandleEvidenceControl.Result result) {
        var q = result.job().request();
        var known = result.acquiredAt();
        var revisions = result.evidence();
        require(known != null && !known.isBefore(q.knownBy()) && revisions != null && revisions.isArray()
                && revisions.size() <= 32);
        var binding = references.resolve(q.canonicalInstrumentId(), q.provider().toLowerCase(java.util.Locale.ROOT),
                q.instrumentToken(), q.bucketStart(), q.bucketEnd().minusNanos(1), known);
        require(binding.reason() == Reason.ACCEPTED);
        var recovered = new ArrayList<CanonicalObservation>();
        long sequence = Math.max(1, q.firstSequence());
        for (var row : revisions) {
            var payload = row.path("payload");
            var recorded = requiredTime(row, "recordedAt");
            var published = time(row, "publishedAt");
            var old = candle(payload.path("originalCandle"), q.instrumentToken());
            var next = candle(payload.path("correctedCandle"), q.instrumentToken());
            var applied = requiredTime(payload, "appliedAt");
            var id = uuid(requiredText(payload, "correctionId"));
            require(sequence <= q.lastSequence() && integer(payload, "correctionSequence", true) == sequence
                    && q.provider().equals(requiredText(payload, "recoveryProvider"))
                    && q.canonicalInstrumentId().equals(uuid(requiredText(payload, "recoveryCanonicalId")))
                    && !recorded.isAfter(q.knownBy()) && !applied.isAfter(q.knownBy())
                    && !applied.isBefore(q.bucketEnd()) && (published == null || !published.isAfter(known))
                    && recoveryBar(q, old, applied, binding.binding(), known)
                    && recoveryBar(q, next, applied, binding.binding(), known)
                    && (sequence < q.lastSequence() || q.anchorCorrectionId().equals(id)));
            if (q.firstSequence() == 0 && sequence == 1) {
                recovered.add(recoveredObservation(q, binding, known, null, CutIdentity.id("outbox-original", id), old));
            }
            recovered.add(recoveredObservation(q, binding, known, published, id,
                    new Correction(id, (int) sequence, applied, requiredText(payload, "reason"), old, next)));
            sequence++;
        }
        require(sequence == (long) q.lastSequence() + 1);
        return List.copyOf(recovered);
    }

    private boolean recoveryBar(CandleEvidenceControl.Request q, Candle bar, Instant recorded,
                                Binding binding, Instant known) {
        return bar.bucketStartTime().equals(q.bucketStart()) && bar.bucketEndTime().equals(q.bucketEnd())
                && bar.timeFrame().equals(q.timeFrame()) && bar.isClosed() && !bar.isSynthetic()
                && validCandleClock(bar, recorded, known) && validCandleDuration(bar, binding, known);
    }

    private CanonicalObservation recoveredObservation(CandleEvidenceControl.Request q, ReferenceSnapshot.Resolution binding,
                                                       Instant known, Instant published, UUID sourceId, Body body) {
        var type = body instanceof Candle ? "OUTBOX_BEFORE_IMAGE" : "CANDLE_CORRECTED";
        var source = new Source("mbdc-candle-correction-evidence", -1, -1, q.canonicalInstrumentId().toString(),
                sourceId, type, 1, q.instrumentToken(), null, null, null);
        var clocks = new Clocks(q.bucketEnd(), null, null, null, null, published, null,
                known, known, known, TimestampSource.MISSING);
        return new CanonicalObservation(1, CutIdentity.id("outbox-observation", q.canonicalInstrumentId(), sourceId),
                source, binding.binding(), clocks, new Quality(true, Reason.ACCEPTED, false, references.generation(),
                false, binding.expiresAt()), body);
    }

    private Result reject(Input input, byte[] value, UUID eventId, Integer schema, Reason reason) {
        return new Result(null, new Disposition(1, input.topic(), input.partition(), input.offset(), eventId,
                schema, reason, reason == Reason.MISSING_REFERENCE, digest(value), references.generation()));
    }

    static String digest(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value == null ? new byte[0] : value));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Quote quote(JsonNode node) {
        JsonNode depth = node.get("marketDepth");
        return new Quote(price(node, "lastPrice", true), integer(node, "lastTradedQuantity", false),
                number(node, "totalVolume", false), price(node, "averagePrice", false),
                number(node, "openInterest", false), number(node, "oiDayHigh", false),
                number(node, "oiDayLow", false), depth == null || depth.isNull() ? null
                        : new Depth(levels(depth.path("bids")), levels(depth.path("asks"))),
                integer(node, "totalBuyQuantity", false), integer(node, "totalSellQuantity", false));
    }

    private static List<Level> levels(JsonNode node) {
        require(node.isArray() && node.size() <= 5);
        List<Level> result = new ArrayList<>(node.size());
        for (JsonNode level : node) {
            var price = price(level, "price", true);
            var quantity = integer(level, "quantity", true);
            var count = integer(level, "orderCount", true);
            require(price.signum() != 0 || quantity == 0 && count == 0);
            result.add(new Level(price, quantity, count));
        }
        return result;
    }

    private static Candle candle(JsonNode node, long token) {
        require(number(node, "instrumentToken", true) == token);
        Instant start = requiredTime(node, "bucketStartTime");
        Instant end = requiredTime(node, "bucketEndTime");
        require(start.isBefore(end));
        BigDecimal open = price(node, "open", true);
        BigDecimal high = price(node, "high", true);
        BigDecimal low = price(node, "low", true);
        BigDecimal close = price(node, "close", true);
        require(low.signum() > 0 && high.compareTo(open.max(close)) >= 0 && low.compareTo(open.min(close)) <= 0);
        return new Candle(start, end, requiredText(node, "timeFrame"), open, high, low, close,
                number(node, "volume", true), number(node, "openInterest", false), integer(node, "tickCount", true),
                bool(node, "isClosed"), bool(node, "isSynthetic"), requiredTime(node, "generatedAt"));
    }

    private static boolean bool(JsonNode node, String key) {
        require(node.path(key).isBoolean());
        return node.path(key).booleanValue();
    }

    private static BigDecimal price(JsonNode node, String key, boolean required) {
        var value = node.path(key);
        if (!required && (value.isNull() || value.isMissingNode())) {
            return null;
        }
        require(value.isNumber());
        BigDecimal price = value.decimalValue();
        require(price.signum() >= 0 && price.precision() <= 32 && Math.abs((long) price.scale()) <= 18);
        return price;
    }

    private static Long number(JsonNode node, String key, boolean required) {
        var value = node.path(key);
        if (!required && (value.isNull() || value.isMissingNode())) {
            return null;
        }
        require(value.isIntegralNumber() && value.canConvertToLong()
                && (value.longValue() >= 0 || key.equals("producerEpochNanos")));
        return value.longValue();
    }

    private static Integer integer(JsonNode node, String key, boolean required) {
        Long value = number(node, key, required);
        return value == null ? null : Math.toIntExact(value);
    }

    private static String text(JsonNode node, String key) {
        var value = node.path(key);
        if (value.isNull() || value.isMissingNode()) {
            return null;
        }
        require(value.isTextual() && value.asText().length() <= 1024);
        return value.asText();
    }

    private static String requiredText(JsonNode node, String key) {
        String value = text(node, key);
        require(value != null && !value.isBlank());
        return value;
    }

    private static Instant time(JsonNode node, String key) {
        String value = text(node, key);
        return value == null ? null : Instant.parse(value);
    }

    private static Instant requiredTime(JsonNode node, String key) {
        Instant value = time(node, key);
        require(value != null);
        return value;
    }

    private static UUID optionalUuid(String value) {
        return value == null ? null : uuid(value);
    }

    private static UUID uuid(String value) {
        UUID id = UUID.fromString(value);
        require(id.toString().equalsIgnoreCase(value));
        return id;
    }

    private static boolean validCandleClock(Candle bar, Instant publication, Instant receipt) {
        return !bar.generatedAt().isAfter(publication.plusSeconds(2))
                && !bar.generatedAt().isAfter(receipt.plusSeconds(2))
                && (!bar.isClosed() || !bar.generatedAt().plusSeconds(2).isBefore(bar.bucketEndTime()));
    }

    private boolean validCandleDuration(Candle bar, Binding binding, Instant knownAt) {
        long seconds = Candle.nominalSeconds(bar.timeFrame());
        Instant start = bar.bucketStartTime();
        if ("ONE_DAY".equals(bar.timeFrame())) return bar.bucketEndTime().isBefore(start.plusSeconds(seconds))
                && references.closesSession(binding, start, bar.bucketEndTime(), knownAt);
        if (seconds == 0 || start.getNano() != 0 || Math.floorMod(start.getEpochSecond(), seconds) != 0) return false;
        Instant nominalEnd = start.plusSeconds(seconds);
        return nominalEnd.equals(bar.bucketEndTime()) || (bar.bucketEndTime().isBefore(nominalEnd)
                && references.closesSession(binding, start, bar.bucketEndTime(), knownAt));
    }

    private static boolean future(Instant instant, Instant limit) {
        return instant != null && instant.isAfter(limit);
    }

    private static void require(boolean condition) {
        if (!condition) {
            throw new IllegalArgumentException("Invalid frozen MBDC observation");
        }
    }
}
