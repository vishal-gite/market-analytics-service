package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CandleCorrectionDeserializerTest {

    private final CandleCorrectionDeserializer deserializer = new CandleCorrectionDeserializer(new CandleBarDeserializer());
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void parsesServiceOneCandleCorrectionRecordShapeIncludingEnumTimeFrame() throws Exception {
        var payload = mapper.readTree("""
                {
                  "correctionId": "8f14e45f-ceea-467e-bef1-20dc2e7c7a6f",
                  "instrumentToken": 256265,
                  "bucketStartTime": "2026-11-10T09:30:00Z",
                  "timeFrame": "ONE_MINUTE",
                  "originalCandle": {
                    "instrumentToken": 256265,
                    "bucketStartTime": "2026-11-10T09:30:00Z",
                    "bucketEndTime": "2026-11-10T09:31:00Z",
                    "timeFrame": "ONE_MINUTE",
                    "open": 100, "high": 101, "low": 99, "close": 100,
                    "volume": 1000, "tickCount": 10, "isClosed": true, "isSynthetic": false,
                    "generatedAt": "2026-11-10T09:31:01Z"
                  },
                  "correctedCandle": {
                    "instrumentToken": 256265,
                    "bucketStartTime": "2026-11-10T09:30:00Z",
                    "bucketEndTime": "2026-11-10T09:31:00Z",
                    "timeFrame": "ONE_MINUTE",
                    "open": 100, "high": 103, "low": 99, "close": 102.5,
                    "volume": 1200, "tickCount": 12, "isClosed": true, "isSynthetic": false,
                    "generatedAt": "2026-11-10T09:32:05Z"
                  },
                  "reason": "LATE_TICK_ARRIVAL",
                  "appliedAt": "2026-11-10T09:32:05Z"
                }
                """);

        var outcome = deserializer.deserialize(payload, 256265);

        assertTrue(outcome.valid(), outcome.errorMessage());
        assertEquals("8f14e45f-ceea-467e-bef1-20dc2e7c7a6f", outcome.payload().correctionId().toString());
        assertEquals("1m", outcome.payload().timeFrameCode());
        assertEquals(0, new java.math.BigDecimal("100").compareTo(outcome.payload().originalCandle().close()));
        assertEquals(0, new java.math.BigDecimal("102.5").compareTo(outcome.payload().correctedCandle().close()));
        assertEquals("LATE_TICK_ARRIVAL", outcome.payload().reason());
    }

    @Test
    void rejectsPayloadMissingCorrectionId() throws Exception {
        var payload = mapper.readTree("""
                {
                  "instrumentToken": 256265,
                  "bucketStartTime": "2026-11-10T09:30:00Z",
                  "timeFrame": "ONE_MINUTE"
                }
                """);

        var outcome = deserializer.deserialize(payload, 256265);

        assertFalse(outcome.valid());
    }

    @Test
    void rejectsNullPayloadNode() {
        var outcome = deserializer.deserialize(null, 256265);

        assertFalse(outcome.valid());
    }
}
