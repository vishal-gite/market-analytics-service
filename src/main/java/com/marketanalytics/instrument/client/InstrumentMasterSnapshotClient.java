package com.marketanalytics.instrument.client;

import com.marketanalytics.instrument.client.MarketDataInstrumentClient.UpstreamDerivativeContractDto;
import com.marketanalytics.instrument.client.MarketDataInstrumentClient.UpstreamExchangeInstrumentDto;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * High-level snapshot loader that downloads the active Instrument Master version,
 * spot/volatility indices (NIFTY 50, BANKNIFTY, INDIA VIX), and all active derivative chains
 * from Service 1 in a single coordinated operation.
 */
@Component
public class InstrumentMasterSnapshotClient {

    private static final Logger log = LoggerFactory.getLogger(InstrumentMasterSnapshotClient.class);

    // Well-known NSE spot index tokens used as fallback if symbol endpoint is not yet populated
    private static final long NIFTY_50_DEFAULT_TOKEN = 256265L;
    private static final long NIFTY_BANK_DEFAULT_TOKEN = 260105L;
    private static final long INDIA_VIX_DEFAULT_TOKEN = 264969L;
    private static final BigDecimal DEFAULT_INDEX_TICK_SIZE = new BigDecimal("0.05");

    private final MarketDataInstrumentClient instrumentClient;
    private final List<String> configuredUnderlyings;

    public InstrumentMasterSnapshotClient(
            MarketDataInstrumentClient instrumentClient,
            @Value("${analytics.market.underlyings:NIFTY,BANKNIFTY}") List<String> configuredUnderlyings
    ) {
        this.instrumentClient = instrumentClient;
        this.configuredUnderlyings = (configuredUnderlyings == null || configuredUnderlyings.isEmpty())
                ? List.of("NIFTY", "BANKNIFTY")
                : configuredUnderlyings;
    }

    public record MasterCatalogSnapshot(
            InstrumentMasterVersion masterVersion,
            List<AnalyticsInstrument> instruments
    ) {}

    public Optional<MasterCatalogSnapshot> downloadCompleteActiveSnapshot() {
        Optional<InstrumentMasterVersion> versionOpt = instrumentClient.fetchActiveMasterVersion();
        if (versionOpt.isEmpty()) {
            log.warn("Cannot download instrument snapshot: Service 1 returned no active master version.");
            return Optional.empty();
        }

        InstrumentMasterVersion version = versionOpt.get();
        UUID versionId = version.versionId();
        Map<Long, AnalyticsInstrument> byToken = new LinkedHashMap<>();

        // 1. Load Spot & Volatility Underlyings (NIFTY 50, NIFTY BANK, INDIA VIX)
        loadUnderlyingIndices(versionId, byToken);

        // 2. Load Derivative Chains per configured underlying across all exchange-listed expiries
        for (String rawUnderlying : configuredUnderlyings) {
            String underlying = normalizeUnderlyingSymbol(rawUnderlying);
            List<LocalDate> expiries = instrumentClient.fetchAvailableExpiries(underlying);

            if (expiries.isEmpty()) {
                // Fallback: try fetching full chain without expiry filter
                List<UpstreamDerivativeContractDto> chain = instrumentClient.fetchDerivativeChain(underlying, null);
                mapDerivativeChain(chain, versionId, byToken);
            } else {
                for (LocalDate expiry : expiries) {
                    List<UpstreamDerivativeContractDto> chain = instrumentClient.fetchDerivativeChain(underlying, expiry);
                    mapDerivativeChain(chain, versionId, byToken);
                    if (!hasOptionChain(byToken, underlying, expiry)) {
                        log.warn("Rejecting incomplete Instrument Master snapshot [versionId={}]: no valid options for {} expiry {}",
                                versionId, underlying, expiry);
                        return Optional.empty();
                    }
                }
            }
        }

        List<String> underlyingsWithoutOptions = configuredUnderlyings().stream()
                .filter(underlying -> !hasOptionChain(byToken, underlying, null))
                .toList();
        if (!underlyingsWithoutOptions.isEmpty()) {
            log.warn("Rejecting incomplete Instrument Master snapshot [versionId={}]: no option contracts for {}",
                    versionId, underlyingsWithoutOptions);
            return Optional.empty();
        }

        log.info("Downloaded complete Instrument Master snapshot [versionId={}, number={}]: {} total instruments resolved.",
                versionId, version.versionNumber(), byToken.size());

        return Optional.of(new MasterCatalogSnapshot(version, new ArrayList<>(byToken.values())));
    }

    public List<String> configuredUnderlyings() {
        return configuredUnderlyings.stream()
                .map(InstrumentMasterSnapshotClient::normalizeUnderlyingSymbol)
                .distinct()
                .toList();
    }

    private boolean hasOptionChain(
            Map<Long, AnalyticsInstrument> instruments,
            String underlying,
            LocalDate expiry
    ) {
        List<OptionContractMetadata> options = instruments.values().stream()
                .filter(OptionContractMetadata.class::isInstance)
                .map(OptionContractMetadata.class::cast)
                .filter(option -> option.underlyingSymbol().equals(underlying)
                        && (expiry == null || option.expiryDate().equals(expiry)))
                .toList();
        return options.stream().anyMatch(OptionContractMetadata::isCall)
                && options.stream().anyMatch(OptionContractMetadata::isPut);
    }

    private void loadUnderlyingIndices(UUID versionId, Map<Long, AnalyticsInstrument> target) {
        UnderlyingMetadata niftySpot = resolveSpotIndex(
                "NSE", "NIFTY 50", "NIFTY", NIFTY_50_DEFAULT_TOKEN, versionId, false
        );
        target.put(niftySpot.instrumentToken(), niftySpot);

        UnderlyingMetadata bankNiftySpot = resolveSpotIndex(
                "NSE", "NIFTY BANK", "BANKNIFTY", NIFTY_BANK_DEFAULT_TOKEN, versionId, false
        );
        target.put(bankNiftySpot.instrumentToken(), bankNiftySpot);

        UnderlyingMetadata indiaVix = resolveSpotIndex(
                "NSE", "INDIA VIX", "INDIA VIX", INDIA_VIX_DEFAULT_TOKEN, versionId, true
        );
        target.put(indiaVix.instrumentToken(), indiaVix);
    }

    private UnderlyingMetadata resolveSpotIndex(
            String exchange,
            String tradingSymbol,
            String canonicalUnderlying,
            long fallbackToken,
            UUID versionId,
            boolean isVolatilityIndex
    ) {
        Optional<UpstreamExchangeInstrumentDto> dtoOpt = instrumentClient.fetchInstrumentBySymbol(exchange, tradingSymbol);
        long token = dtoOpt.map(UpstreamExchangeInstrumentDto::instrumentToken).orElse(fallbackToken);
        BigDecimal tickSize = dtoOpt.map(UpstreamExchangeInstrumentDto::tickSize)
                .filter(t -> t != null && t.compareTo(BigDecimal.ZERO) > 0)
                .orElse(DEFAULT_INDEX_TICK_SIZE);

        if (isVolatilityIndex) {
            return UnderlyingMetadata.createVolatilityIndex(
                    token, versionId, tradingSymbol, canonicalUnderlying, exchange, tickSize
            );
        }
        return UnderlyingMetadata.createSpotIndex(
                token, versionId, tradingSymbol, canonicalUnderlying, exchange, tickSize
        );
    }

    private void mapDerivativeChain(
            List<UpstreamDerivativeContractDto> chain,
            UUID fallbackVersionId,
            Map<Long, AnalyticsInstrument> target
    ) {
        if (chain == null || chain.isEmpty()) {
            return;
        }
        for (UpstreamDerivativeContractDto dto : chain) {
            try {
                UUID effectiveVersionId = dto.versionId() != null ? dto.versionId() : fallbackVersionId;
                String underlying = normalizeUnderlyingSymbol(dto.underlying());
                String exchange = (dto.exchange() == null || dto.exchange().isBlank()) ? "NFO" : dto.exchange().trim().toUpperCase();
                int lotSize = dto.lotSize() > 0 ? dto.lotSize() : 1;
                BigDecimal tickSize = (dto.tickSize() != null && dto.tickSize().compareTo(BigDecimal.ZERO) > 0)
                        ? dto.tickSize()
                        : DEFAULT_INDEX_TICK_SIZE;

                if (dto.isOptionContract()) {
                    OptionContractMetadata.OptionType optType = OptionContractMetadata.OptionType.fromString(dto.optionType());
                    OptionContractMetadata option = OptionContractMetadata.createIndexOption(
                            dto.instrumentToken(),
                            effectiveVersionId,
                            dto.tradingSymbol(),
                            underlying,
                            dto.expiryDate(),
                            dto.strikePrice(),
                            optType,
                            exchange,
                            exchange + "-OPT",
                            lotSize,
                            tickSize,
                            true
                    );
                    target.put(option.instrumentToken(), option);
                } else {
                    FuturesContractMetadata future = FuturesContractMetadata.createIndexFuture(
                            dto.instrumentToken(),
                            effectiveVersionId,
                            dto.tradingSymbol(),
                            underlying,
                            dto.expiryDate(),
                            exchange,
                            exchange + "-FUT",
                            lotSize,
                            tickSize,
                            true
                    );
                    target.put(future.instrumentToken(), future);
                }
            } catch (Exception e) {
                log.warn("Skipping invalid upstream derivative contract token={} symbol={}: {}",
                        dto.instrumentToken(), dto.tradingSymbol(), e.getMessage());
            }
        }
    }

    public static String normalizeUnderlyingSymbol(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        return switch (raw.trim().toUpperCase()) {
            case "NIFTY 50", "NIFTY50", "NIFTY" -> "NIFTY";
            case "NIFTY BANK", "BANKNIFTY", "BANK NIFTY" -> "BANKNIFTY";
            case "NIFTY FIN SERVICE", "FINNIFTY" -> "FINNIFTY";
            case "INDIA VIX", "INDIAVIX", "VIX" -> "INDIA VIX";
            default -> raw.trim().toUpperCase();
        };
    }
}