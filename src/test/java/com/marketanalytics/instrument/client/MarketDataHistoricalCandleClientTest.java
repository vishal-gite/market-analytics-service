package com.marketanalytics.instrument.client;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.queryParam;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestToUriTemplate;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class MarketDataHistoricalCandleClientTest {

    @Test
    void mapsServiceOneHistoricalCandleFieldsAndSyntheticFlag() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://market-data");
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        server.expect(requestToUriTemplate(
                        "http://market-data/api/v1/historical/candles/123?from={from}&to={to}&timeFrame=ONE_MINUTE",
                        "2026-01-05T03:45:00Z",
                        "2026-01-05T03:46:00Z"
                ))
                .andExpect(method(HttpMethod.GET))
                .andExpect(queryParam("timeFrame", "ONE_MINUTE"))
                .andRespond(withSuccess("""
                        [{
                          "instrumentToken":123,
                          "bucketStartTime":"2026-01-05T03:45:00Z",
                          "bucketEndTime":"2026-01-05T03:46:00Z",
                          "timeFrame":"ONE_MINUTE",
                          "open":100.0,"high":101.0,"low":99.0,"close":100.5,
                          "volume":500,"openInterest":null,"tickCount":12,
                          "isClosed":true,"isSynthetic":true,"generatedAt":"2026-01-05T03:46:00Z"
                        }]
                        """, MediaType.APPLICATION_JSON));
        MarketDataHistoricalCandleClient client = new MarketDataHistoricalCandleClient(builder.build());

        var candles = client.fetchCandles(
                123L,
                Instant.parse("2026-01-05T03:45:00Z"),
                Instant.parse("2026-01-05T03:46:00Z"),
                "1m"
        );

        assertEquals(1, candles.size());
        assertEquals("1m", candles.getFirst().timeframeCode());
        assertFalse(candles.getFirst().isValidRealTradedBar());
        server.verify();
    }
}
