package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleCorrectionPayload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Deserializes and validates Service 1's {@code CandleCorrectionRecord} payload (G2/X2):
 * a late-arriving tick that retroactively corrected an already-closed candle. Reuses
 * {@link CandleBarDeserializer} to parse the nested originalCandle/correctedCandle
 * OHLCV snapshots since they are plain CandleBar objects.
 */
@Component
public class CandleCorrectionDeserializer {

    public record CandleCorrectionDeserializationOutcome(
            boolean valid,
            CandleCorrectionPayload payload,
            String errorMessage
    ) {
        public static CandleCorrectionDeserializationOutcome ok(CandleCorrectionPayload payload) {
            return new CandleCorrectionDeserializationOutcome(true, payload, null);
        }

        public static CandleCorrectionDeserializationOutcome invalid(String error) {
            return new CandleCorrectionDeserializationOutcome(false, null, error);
        }
    }

    private final CandleBarDeserializer candleBarDeserializer;

    public CandleCorrectionDeserializer(CandleBarDeserializer candleBarDeserializer) {
        this.candleBarDeserializer = candleBarDeserializer;
    }

    public CandleCorrectionDeserializationOutcome deserialize(JsonNode payloadNode, long envelopeInstrumentToken) {
        if (payloadNode == null || payloadNode.isNull() || !payloadNode.isObject()) {
            return CandleCorrectionDeserializationOutcome.invalid("Candle correction payload node is null or not a JSON object");
        }

        try {
            String rawCorrectionId = NormalizedTickDeserializer.extractNullableText(payloadNode, "correctionId");
            if (rawCorrectionId == null) {
                return CandleCorrectionDeserializationOutcome.invalid("Missing correctionId in candle correction payload");
            }
            UUID correctionId;
            try {
                correctionId = UUID.fromString(rawCorrectionId);
            } catch (IllegalArgumentException iae) {
                return CandleCorrectionDeserializationOutcome.invalid("Malformed correctionId UUID: " + rawCorrectionId);
            }

            long token = NormalizedTickDeserializer.extractLongOrDefault(payloadNode, "instrumentToken", envelopeInstrumentToken);
            if (token <= 0L) {
                return CandleCorrectionDeserializationOutcome.invalid("Invalid non-positive instrumentToken in candle correction payload: " + token);
            }

            Instant bucketStart = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "bucketStartTime");
            if (bucketStart == null) {
                return CandleCorrectionDeserializationOutcome.invalid("Missing bucketStartTime in candle correction payload");
            }

            String rawTf = NormalizedTickDeserializer.extractNullableText(payloadNode, "timeFrame");
            String timeFrameCode = CandleBarDeserializer.normalizeTimeFrameCode(rawTf, "1m");

            JsonNode originalNode = payloadNode.get("originalCandle");
            JsonNode correctedNode = payloadNode.get("correctedCandle");
            if (originalNode == null || correctedNode == null) {
                return CandleCorrectionDeserializationOutcome.invalid("Missing originalCandle/correctedCandle in candle correction payload");
            }

            var originalOutcome = candleBarDeserializer.deserialize(originalNode, token, timeFrameCode);
            if (!originalOutcome.valid()) {
                return CandleCorrectionDeserializationOutcome.invalid("Invalid originalCandle: " + originalOutcome.errorMessage());
            }
            var correctedOutcome = candleBarDeserializer.deserialize(correctedNode, token, timeFrameCode);
            if (!correctedOutcome.valid()) {
                return CandleCorrectionDeserializationOutcome.invalid("Invalid correctedCandle: " + correctedOutcome.errorMessage());
            }

            String reason = NormalizedTickDeserializer.extractNullableText(payloadNode, "reason");
            Instant appliedAt = NormalizedTickDeserializer.extractNullableInstant(payloadNode, "appliedAt");
            if (appliedAt == null) {
                appliedAt = Instant.now();
            }

            CandleBarPayload original = originalOutcome.payload();
            CandleBarPayload corrected = correctedOutcome.payload();

            CandleCorrectionPayload correction = new CandleCorrectionPayload(
                    correctionId,
                    token,
                    bucketStart,
                    timeFrameCode,
                    original,
                    corrected,
                    reason != null ? reason : "UNSPECIFIED",
                    appliedAt
            );

            return CandleCorrectionDeserializationOutcome.ok(correction);
        } catch (Exception e) {
            return CandleCorrectionDeserializationOutcome.invalid("Failed parsing CandleCorrectionRecord payload: " + e.getMessage());
        }
    }
}
