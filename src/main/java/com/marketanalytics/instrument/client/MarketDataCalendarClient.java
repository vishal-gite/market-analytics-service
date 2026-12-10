package com.marketanalytics.instrument.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;

/**
 * Client adapter for Service 1's TradingCalendarService REST API.
 * Provides authoritative IST trading session windows and holiday checks.
 */
@Component
public class MarketDataCalendarClient {

    private static final Logger log = LoggerFactory.getLogger(MarketDataCalendarClient.class);
    public static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");
    private final RestClient restClient;

    @Autowired
    public MarketDataCalendarClient(
            @Value("${analytics.upstream.market-data-service.base-url:http://localhost:8080}") String baseUrl,
            @Value("${analytics.upstream.market-data-service.api-token:}") String serviceApiToken,
            @Value("${analytics.upstream.market-data-service.connect-timeout-ms:3000}") int connectTimeoutMs,
            @Value("${analytics.upstream.market-data-service.read-timeout-ms:5000}") int readTimeoutMs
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

    public MarketDataCalendarClient(RestClient restClient) {
        this.restClient = restClient;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record TradingSessionScheduleDto(
            @JsonProperty("date")
            LocalDate sessionDate,
            boolean isTradingDay,
            @JsonProperty("tradingStart")
            java.time.LocalTime tradingStart,
            @JsonProperty("tradingEnd")
            java.time.LocalTime tradingEnd
    ) {
        public ZonedDateTime sessionCloseInstant() {
            if (!isTradingDay || tradingEnd == null) {
                throw new IllegalStateException("Service 1 returned no trading-session close for " + sessionDate);
            }
            return ZonedDateTime.of(sessionDate, tradingEnd, IST_ZONE);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record ExpiryResolutionDto(LocalDate actualSettlementExpiry) {}

    public Optional<TradingSessionScheduleDto> fetchTradingSession(LocalDate date) {
        try {
            TradingSessionScheduleDto dto = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/calendar/schedule/NSE_FNO")
                            .queryParam("date", date)
                            .build())
                    .retrieve()
                    .body(TradingSessionScheduleDto.class);
            return Optional.ofNullable(dto);
        } catch (Exception e) {
            log.warn("Failed fetching Service 1 trading schedule for date {}", date, e);
            return Optional.empty();
        }
    }

    public ZonedDateTime resolveExpirySettlementTimestamp(LocalDate expiryDate) {
        TradingSessionScheduleDto schedule = fetchTradingSession(expiryDate)
                .orElseThrow(() -> new IllegalStateException("Service 1 trading calendar is unavailable for " + expiryDate));
        if (schedule.isTradingDay()) {
            return schedule.sessionCloseInstant();
        }

        ExpiryResolutionDto resolution;
        try {
            resolution = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/calendar/expiry/resolve")
                            .queryParam("theoreticalExpiry", expiryDate)
                            .queryParam("segment", "NSE_FNO")
                            .build())
                    .retrieve()
                    .body(ExpiryResolutionDto.class);
        } catch (Exception e) {
            throw new IllegalStateException("Failed resolving expiry date through Service 1 calendar for " + expiryDate, e);
        }
        if (resolution == null || resolution.actualSettlementExpiry() == null) {
            throw new IllegalStateException("Service 1 returned no resolved expiry date for " + expiryDate);
        }
        return fetchTradingSession(resolution.actualSettlementExpiry())
                .filter(TradingSessionScheduleDto::isTradingDay)
                .map(TradingSessionScheduleDto::sessionCloseInstant)
                .orElseThrow(() -> new IllegalStateException(
                        "Service 1 returned no valid settlement session for " + resolution.actualSettlementExpiry()));
    }

    public TradingSessionScheduleDto getEffectiveSessionSchedule(LocalDate date) {
        return fetchTradingSession(date)
                .orElseThrow(() -> new IllegalStateException("Service 1 trading calendar is unavailable for " + date));
    }
}