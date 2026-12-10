package com.marketanalytics.instrument.client;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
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
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * REST client adapter for Service 1's InstrumentController endpoints.
 * Used strictly during bootstrap, scheduled master refreshes, and version changes—never on the per-tick hot path.
 */
@Component
public class MarketDataInstrumentClient {

    private static final Logger log = LoggerFactory.getLogger(MarketDataInstrumentClient.class);

    private final RestClient restClient;

    @Autowired
    public MarketDataInstrumentClient(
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

    public MarketDataInstrumentClient(RestClient restClient) {
        this.restClient = restClient;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamMasterVersionDto(
            UUID versionId,
            long versionNumber,
            String sourceUrl,
            @JsonAlias("totalInstruments")
            int totalRecords,
            int equityCount,
            @JsonAlias("totalDerivatives")
            int derivativeCount,
            String checksumSha256,
            String status,
            Instant activatedAt,
            Instant createdAt
    ) {
        public InstrumentMasterVersion toDomain() {
            return new InstrumentMasterVersion(
                    versionId,
                    versionNumber,
                    checksumSha256 != null ? checksumSha256 : "UNKNOWN",
                    status != null ? status : "ACTIVE",
                    totalRecords,
                    equityCount,
                    derivativeCount,
                    activatedAt != null ? activatedAt : Instant.now(),
                    createdAt != null ? createdAt : Instant.now(),
                    Instant.now()
            );
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamExchangeInstrumentDto(
            long instrumentToken,
            UUID versionId,
            long exchangeToken,
            String tradingSymbol,
            String name,
            BigDecimal lastPrice,
            BigDecimal tickSize,
            int lotSize,
            String instrumentType,
            String segment,
            String exchange,
            boolean isActive
    ) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UpstreamDerivativeContractDto(
            long instrumentToken,
            UUID versionId,
            String underlying,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            String optionType,
            int lotSize,
            BigDecimal tickSize,
            String contractType,
            String tradingSymbol,
            String exchange
    ) {
        public boolean isOptionContract() {
            return optionType != null && !optionType.isBlank() && strikePrice != null && strikePrice.compareTo(BigDecimal.ZERO) > 0;
        }
    }

    /**
     * Calls GET /api/v1/instruments/master/active
     */
    public Optional<InstrumentMasterVersion> fetchActiveMasterVersion() {
        try {
            UpstreamMasterVersionDto dto = restClient.get()
                    .uri("/api/v1/instruments/master/active")
                    .retrieve()
                    .body(UpstreamMasterVersionDto.class);
            return dto != null && dto.versionId() != null ? Optional.of(dto.toDomain()) : Optional.empty();
        } catch (Exception e) {
            log.error("Failed fetching active instrument master version from Service 1", e);
            return Optional.empty();
        }
    }

    /**
     * Calls GET /api/v1/instruments/derivatives/expiries?underlying={underlying}
     */
    public List<LocalDate> fetchAvailableExpiries(String underlying) {
        try {
            List<LocalDate> expiries = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/derivatives/expiries")
                            .queryParam("underlying", underlying)
                            .build())
                    .retrieve()
                    .body(new ParameterizedTypeReference<List<LocalDate>>() {});
            return expiries != null ? expiries : Collections.emptyList();
        } catch (Exception e) {
            log.error("Failed fetching available expiries for underlying [{}] from Service 1", underlying, e);
            throw new IllegalStateException(
                    "Service 1 failed fetching derivative expiries for underlying " + underlying, e);
        }
    }

    /**
     * Calls GET /api/v1/instruments/derivatives/chain?underlying={underlying}&expiry={expiry}
     */
    public List<UpstreamDerivativeContractDto> fetchDerivativeChain(String underlying, LocalDate expiry) {
        try {
            List<UpstreamDerivativeContractDto> chain = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/derivatives/chain")
                            .queryParam("underlying", underlying)
                            .queryParamIfPresent("expiry", Optional.ofNullable(expiry))
                            .build())
                    .retrieve()
                    .body(new ParameterizedTypeReference<List<UpstreamDerivativeContractDto>>() {});
            return chain != null ? chain : Collections.emptyList();
        } catch (Exception e) {
            log.error("Failed fetching derivative chain for underlying [{}], expiry [{}] from Service 1",
                    underlying, expiry, e);
            throw new IllegalStateException(
                    "Service 1 failed fetching derivative chain for " + underlying + " expiry " + expiry, e);
        }
    }

    /**
     * Calls GET /api/v1/instruments/token/{instrumentToken}
     */
    public Optional<UpstreamExchangeInstrumentDto> fetchInstrumentByToken(long instrumentToken) {
        try {
            UpstreamExchangeInstrumentDto dto = restClient.get()
                    .uri("/api/v1/instruments/token/{instrumentToken}", instrumentToken)
                    .retrieve()
                    .body(UpstreamExchangeInstrumentDto.class);
            return Optional.ofNullable(dto);
        } catch (Exception e) {
            log.debug("Could not resolve token {} via Service 1 /token endpoint: {}", instrumentToken, e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * Calls GET /api/v1/instruments/symbol/{tradingSymbol}
     */
    public Optional<UpstreamExchangeInstrumentDto> fetchInstrumentBySymbol(String exchange, String tradingSymbol) {
        try {
            UpstreamExchangeInstrumentDto dto = restClient.get()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/v1/instruments/symbol/{tradingSymbol}")
                            .queryParamIfPresent("exchange", Optional.ofNullable(exchange))
                            .build(tradingSymbol))
                    .retrieve()
                    .body(UpstreamExchangeInstrumentDto.class);
            return Optional.ofNullable(dto);
        } catch (Exception e) {
            log.debug("Could not resolve symbol {}:{} via Service 1 /symbol endpoint: {}",
                    exchange, tradingSymbol, e.getMessage());
            return Optional.empty();
        }
    }
}