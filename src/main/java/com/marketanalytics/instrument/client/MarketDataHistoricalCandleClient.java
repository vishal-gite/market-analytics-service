package com.marketanalytics.instrument.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.marketanalytics.ingestion.deserializer.CandleBarDeserializer;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

@Component
public class MarketDataHistoricalCandleClient {

    private static final Logger log = LoggerFactory.getLogger(MarketDataHistoricalCandleClient.class);
    private static final Map<String, String> SERVICE_1_TIMEFRAMES = Map.of(
            "1m", "ONE_MINUTE",
            "3m", "THREE_MINUTE",
            "5m", "FIVE_MINUTE",
            "10m", "TEN_MINUTE",
            "15m", "FIFTEEN_MINUTE",
            "30m", "THIRTY_MINUTE",
            "60m", "ONE_HOUR",
            "1h", "ONE_HOUR",
            "1d", "ONE_DAY"
    );

    private final RestClient restClient;

    @Autowired
    public MarketDataHistoricalCandleClient(
            @Value("${analytics.upstream.market-data-service.base-url:http://localhost:8080}") String baseUrl,
            @Value("${analytics.upstream.market-data-service.api-token:}") String serviceApiToken,
            @Value("${analytics.upstream.market-data-service.connect-timeout-ms:3000}") int connectTimeoutMs,
            @Value("${analytics.upstream.market-data-service.read-timeout-ms:10000}") int readTimeoutMs
    ) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(connectTimeoutMs);
        requestFactory.setReadTimeout(readTimeoutMs);

        RestClient.Builder builder = RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(requestFactory);
        if (serviceApiToken != null && !serviceApiToken.isBlank()) {
            builder.defaultHeader("Authorization", "Bearer " + serviceApiToken.trim());
        }
        this.restClient = builder.build();
    }

    public MarketDataHistoricalCandleClient(RestClient restClient) {
        this.restClient = restClient;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record HistoricalCandleDto(
            long instrumentToken,
            Instant bucketStartTime,
            Instant bucketEndTime,
            String timeFrame,
            BigDecimal open,
            BigDecimal high,
            BigDecimal low,
            BigDecimal close,
            long volume,
            Long openInterest,
            int tickCount,
            boolean isClosed,
            boolean isSynthetic
    ) {
        OhlcBarObservation toObservation(String fallbackTimeframe) {
            return new OhlcBarObservation(
                    instrumentToken,
                    CandleBarDeserializer.normalizeTimeFrameCode(timeFrame, fallbackTimeframe),
                    bucketStartTime,
                    bucketEndTime,
                    open,
                    high,
                    low,
                    close,
                    volume,
                    isClosed,
                    isSynthetic
            );
        }
    }

    public List<OhlcBarObservation> fetchCandles(
            long instrumentToken,
            Instant from,
            Instant to,
            String timeframeCode
    ) {
        if (instrumentToken <= 0L || from == null || to == null || !to.isAfter(from)) {
            throw new IllegalArgumentException("Positive instrument token and a valid [from, to) range are required");
        }
        String normalizedTimeframe = CandleBarDeserializer.normalizeTimeFrameCode(timeframeCode, "1m");
        String service1Timeframe = SERVICE_1_TIMEFRAMES.get(normalizedTimeframe);
        if (service1Timeframe == null) {
            throw new IllegalArgumentException("Unsupported Service 1 historical candle timeframe: " + timeframeCode);
        }
        try {
            List<HistoricalCandleDto> candles = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/historical/candles/{instrumentToken}")
                            .queryParam("from", from)
                            .queryParam("to", to)
                            .queryParam("timeFrame", service1Timeframe)
                            .build(instrumentToken))
                    .retrieve()
                    .body(new ParameterizedTypeReference<>() {});
            if (candles == null) {
                throw new IllegalStateException("Service 1 returned a null historical candle list");
            }
            return candles.stream()
                    .map(candle -> candle.toObservation(normalizedTimeframe))
                    .toList();
        } catch (RuntimeException e) {
            log.error("Failed fetching historical candles from Service 1 [token={}, from={}, to={}, timeframe={}]",
                    instrumentToken, from, to, normalizedTimeframe, e);
            throw new IllegalStateException("Service 1 historical candle request failed", e);
        }
    }
}
