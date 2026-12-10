package com.marketanalytics.instrument.registry;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;

/**
 * Primary read/write contract for the active in-memory Instrument Registry.
 */
public interface InstrumentRegistry {

    record QuarantinedTokenRecord(
            long instrumentToken,
            Instant firstSeenAt,
            Instant lastSeenAt,
            long observationCount,
            String reason
    ) {}

    Optional<InstrumentMasterVersion> getActiveMasterVersion();

    Optional<AnalyticsInstrument> findByToken(long instrumentToken);

    Optional<AnalyticsInstrument> findByIdentity(InstrumentIdentity identity);

    Optional<AnalyticsInstrument> findByTradingSymbol(String exchange, String tradingSymbol);

    Optional<UnderlyingMetadata> findUnderlying(String underlyingSymbol);

    List<LocalDate> getOptionExpiries(String underlyingSymbol);

    List<LocalDate> getFuturesExpiries(String underlyingSymbol);

    NavigableSet<BigDecimal> getAvailableStrikes(String underlyingSymbol, LocalDate expiryDate);

    Optional<OptionContractMetadata> findOptionContract(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionContractMetadata.OptionType optionType
    );

    List<OptionContractMetadata> findOptionsByUnderlyingAndExpiry(String underlyingSymbol, LocalDate expiryDate);

    List<FuturesContractMetadata> findFuturesByUnderlying(String underlyingSymbol);

    Optional<FuturesContractMetadata> findFuturesByUnderlyingAndExpiry(String underlyingSymbol, LocalDate expiryDate);

    Collection<AnalyticsInstrument> getAllActiveInstruments();

    void replaceActiveCatalog(InstrumentMasterVersion masterVersion, Collection<AnalyticsInstrument> instruments);

    void registerInstrument(AnalyticsInstrument instrument);

    void quarantineUnknownToken(long instrumentToken, String reason);

    boolean isTokenQuarantined(long instrumentToken);

    Set<Long> getQuarantinedTokens();

    Optional<QuarantinedTokenRecord> getQuarantineDetails(long instrumentToken);
}