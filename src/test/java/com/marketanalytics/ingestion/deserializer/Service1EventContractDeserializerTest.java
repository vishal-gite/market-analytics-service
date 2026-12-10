package com.marketanalytics.ingestion.deserializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.ingestion.config.AnalyticsKafkaProperties;
import com.marketanalytics.ingestion.config.KafkaTopicSubscriptionConfig;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamTimestampSource;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Service1EventContractDeserializerTest {

    private final MarketEventEnvelopeDeserializer deserializer = new MarketEventEnvelopeDeserializer(
            new ObjectMapper(),
            new NormalizedTickDeserializer(),
            new CandleBarDeserializer(),
            new CandleCorrectionDeserializer(new CandleBarDeserializer()),
            new KafkaTopicSubscriptionConfig(AnalyticsKafkaProperties.defaultProperties())
    );

    @Test
    void acceptsService1TickEnvelopeAndPreservesTimestampAndNullableFields() {
        String payload = """
                {
                  "metadata": {
                    "eventId": "123e4567-e89b-12d3-a456-426614174000",
                    "eventType": "TICK_NORMALIZED",
                    "schemaVersion": 1,
                    "instrumentToken": 256265,
                    "timestamp": "2026-11-10T09:30:01Z",
                    "producerEpochNanos": 123,
                    "traceId": "trace-1",
                    "sourceInstanceId": "market-data"
                  },
                  "payload": {
                    "instrumentToken": 256265,
                    "systemIngressTimestamp": "2026-11-10T09:30:00Z",
                    "lastPrice": 24500.25,
                    "lastTradedQuantity": null,
                    "totalVolume": null,
                    "averagePrice": null,
                    "openInterest": null,
                    "oiDayHigh": null,
                    "oiDayLow": null,
                    "exchangeTimestamp": "2026-11-10T09:29:59Z",
                    "timestampSource": "CLAMPED_SKEW",
                    "marketDepth": null,
                    "totalBuyQuantity": null,
                    "totalSellQuantity": null
                  }
                }
                """;

        var result = deserializer.deserializeEnvelope(
                payload, "marketdata.ticks.normalized", 0, 7, "256265", null
        );

        assertTrue(result.valid(), result.validationFailureReason());
        assertEquals(256265L, result.event().tickPayload().instrumentToken());
        assertEquals("2026-11-10T09:29:59Z", result.event().tickPayload().exchangeTimestamp().toString());
        assertEquals("2026-11-10T09:30:01Z", result.event().metadata().publishedAt().toString());
        assertEquals(UpstreamTimestampSource.CLAMPED_SKEW, result.event().tickPayload().timestampSource());
        assertNull(result.event().tickPayload().openInterest());
        assertNull(result.event().tickPayload().totalVolume());
    }

    @Test
    void acceptsService1CandleEnumAndDoesNotConvertMissingOpenInterestToZero() {
        String payload = """
                {
                  "metadata": {
                    "eventId": "123e4567-e89b-12d3-a456-426614174001",
                    "eventType": "CANDLE_ONE_MINUTE",
                    "schemaVersion": 1,
                    "instrumentToken": 256265,
                    "timestamp": "2026-11-10T09:31:02Z",
                    "producerEpochNanos": 456,
                    "traceId": "trace-2",
                    "sourceInstanceId": "market-data"
                  },
                  "payload": {
                    "instrumentToken": 256265,
                    "bucketStartTime": "2026-11-10T09:30:00Z",
                    "bucketEndTime": "2026-11-10T09:31:00Z",
                    "timeFrame": "ONE_MINUTE",
                    "open": 24500.00,
                    "high": 24510.00,
                    "low": 24490.00,
                    "close": 24505.00,
                    "volume": 1000,
                    "openInterest": null,
                    "tickCount": 12,
                    "isClosed": true,
                    "isSynthetic": true,
                    "generatedAt": "2026-11-10T09:31:01Z"
                  }
                }
                """;

        var result = deserializer.deserializeEnvelope(
                payload, "marketdata.candles.1m", 1, 8, "256265", "1m"
        );

        assertTrue(result.valid(), result.validationFailureReason());
        assertEquals("1m", result.event().candlePayload().timeFrameCode());
        assertTrue(result.event().candlePayload().isSynthetic());
        assertNull(result.event().candlePayload().openInterest());
        assertEquals(1000L, result.event().candlePayload().volume());
    }

    @Test
    void rejectsNegativeCandleOpenInterestInsteadOfNormalizingIt() throws Exception {
        String payload = """
                {
                  "instrumentToken": 256265,
                  "bucketStartTime": "2026-11-10T09:30:00Z",
                  "bucketEndTime": "2026-11-10T09:31:00Z",
                  "timeFrame": "ONE_MINUTE",
                  "open": 100,
                  "high": 101,
                  "low": 99,
                  "close": 100,
                  "volume": 1,
                  "openInterest": -1
                }
                """;
        var outcome = new CandleBarDeserializer().deserialize(
                new ObjectMapper().readTree(payload), 256265, "1m"
        );

        assertFalse(outcome.valid());
    }

    @Test
    void rejectsMissingIngressTimestampInsteadOfInventingOne() throws Exception {
        var payload = new ObjectMapper().readTree("""
                {
                  "instrumentToken": 256265,
                  "lastPrice": 24500.25,
                  "exchangeTimestamp": "2026-11-10T09:29:59Z",
                  "timestampSource": "EXCHANGE_WIRE"
                }
                """);

        var result = new NormalizedTickDeserializer().deserialize(payload, 256265);

        assertFalse(result.valid());
        assertEquals("Missing systemIngressTimestamp in normalized tick payload", result.errorMessage());
    }

    @Test
    void doesNotAssumeExchangeTimestampSourceWhenSourceMetadataIsMissing() throws Exception {
        var payload = new ObjectMapper().readTree("""
                {
                  "instrumentToken": 256265,
                  "systemIngressTimestamp": "2026-11-10T09:30:00Z",
                  "lastPrice": 24500.25,
                  "exchangeTimestamp": "2026-11-10T09:29:59Z"
                }
                """);

        var result = new NormalizedTickDeserializer().deserialize(payload, 256265);

        assertTrue(result.valid(), result.errorMessage());
        assertEquals(UpstreamTimestampSource.MISSING, result.payload().timestampSource());
        assertEquals("2026-11-10T09:29:59Z", result.payload().exchangeTimestamp().toString());
        assertEquals("2026-11-10T09:30:00Z",
                result.payload().effectiveMarketEventTimestamp().toString());
    }
}
