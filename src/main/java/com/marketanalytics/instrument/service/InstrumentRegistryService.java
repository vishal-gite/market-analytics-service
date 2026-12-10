package com.marketanalytics.instrument.service;

import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.registry.InstrumentRegistry;
import com.marketanalytics.instrument.registry.InstrumentVersionRegistry;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.Collection;
import java.util.List;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Primary application service facade for Module 2 (Instrument Metadata & Contract Registry).
 * Consumed by MarketState, Synchronization, Pricing, Volatility, OptionChain, and Futures modules.
 */
@Service
public class InstrumentRegistryService {

    private static final double SECONDS_PER_CALENDAR_YEAR = 365.0 * 24.0 * 3600.0;

    private final InstrumentRegistry activeRegistry;
    private final InstrumentVersionRegistry versionRegistry;
    private final AnalyticsInstrumentResolver instrumentResolver;
    private final MarketDataCalendarClient calendarClient;

    public InstrumentRegistryService(
            InstrumentRegistry activeRegistry,
            InstrumentVersionRegistry versionRegistry,
            AnalyticsInstrumentResolver instrumentResolver,
            MarketDataCalendarClient calendarClient
    ) {
        this.activeRegistry = activeRegistry;
        this.versionRegistry = versionRegistry;
        this.instrumentResolver = instrumentResolver;
        this.calendarClient = calendarClient;
    }

    public InstrumentResolutionResult resolveLiveTickInstrument(long instrumentToken) {
        return instrumentResolver.resolveLiveToken(instrumentToken);
    }

    public InstrumentResolutionResult resolveHistoricalInstrument(
            long instrumentToken,
            UUID masterVersionId,
            Instant observationTimestamp
    ) {
        return instrumentResolver.resolveHistoricalToken(instrumentToken, masterVersionId, observationTimestamp);
    }

    public Optional<InstrumentMasterVersion> getActiveMasterVersion() {
        return activeRegistry.getActiveMasterVersion();
    }

    public Optional<AnalyticsInstrument> findByIdentity(InstrumentIdentity identity) {
        return activeRegistry.findByIdentity(identity);
    }

    public Optional<UnderlyingMetadata> findUnderlying(String underlyingSymbol) {
        return activeRegistry.findUnderlying(underlyingSymbol);
    }

    public List<LocalDate> getAvailableOptionExpiries(String underlyingSymbol) {
        return activeRegistry.getOptionExpiries(underlyingSymbol);
    }

    public List<LocalDate> getAvailableFuturesExpiries(String underlyingSymbol) {
        return activeRegistry.getFuturesExpiries(underlyingSymbol);
    }

    public NavigableSet<BigDecimal> getAvailableStrikes(String underlyingSymbol, LocalDate expiryDate) {
        return activeRegistry.getAvailableStrikes(underlyingSymbol, expiryDate);
    }

    public Optional<BigDecimal> resolveNearestAtmStrike(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal spotPrice
    ) {
        return instrumentResolver.resolveNearestListedAtmStrike(underlyingSymbol, expiryDate, spotPrice);
    }

    public Optional<OptionContractMetadata> findOptionContract(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionContractMetadata.OptionType optionType
    ) {
        return activeRegistry.findOptionContract(underlyingSymbol, expiryDate, strikePrice, optionType);
    }

    public List<OptionContractMetadata> getOptionChainContracts(String underlyingSymbol, LocalDate expiryDate) {
        return activeRegistry.findOptionsByUnderlyingAndExpiry(underlyingSymbol, expiryDate);
    }

    public List<FuturesContractMetadata> getActiveFuturesCurve(String underlyingSymbol, LocalDate valuationDate) {
        return instrumentResolver.resolveActiveFuturesCurve(underlyingSymbol, valuationDate);
    }

    public Optional<FuturesContractMetadata> findFuturesByExpiry(String underlyingSymbol, LocalDate expiryDate) {
        return activeRegistry.findFuturesByUnderlyingAndExpiry(underlyingSymbol, expiryDate);
    }

    /**
     * Resolves the exact exchange expiry settlement timestamp in Asia/Kolkata (IST)
     * using Service 1's Trading Calendar (handling special sessions automatically).
     */
    public Instant resolveExpirySettlementInstant(LocalDate expiryDate) {
        ZonedDateTime settlementZdt = calendarClient.resolveExpirySettlementTimestamp(expiryDate);
        return settlementZdt.toInstant();
    }

    /**
     * Computes exact time-to-expiry in annualized years (T) from valuationTimestamp to the exchange session close on expiryDate.
     * Returns 0.0 if already at or past expiry.
     */
    public double computeTimeToExpiryInYears(LocalDate expiryDate, Instant valuationTimestamp, int dayCountBasis) {
        Instant settlementInstant = resolveExpirySettlementInstant(expiryDate);
        long remainingMillis = Duration.between(valuationTimestamp, settlementInstant).toMillis();
        if (remainingMillis <= 0L) {
            return 0.0;
        }
        double basisDays = dayCountBasis > 0 ? (double) dayCountBasis : 365.0;
        double secondsPerYear = basisDays * 24.0 * 3600.0;
        return (remainingMillis / 1000.0) / secondsPerYear;
    }

    public Collection<AnalyticsInstrument> getAllActiveInstruments() {
        return activeRegistry.getAllActiveInstruments();
    }

    public Set<Long> getQuarantinedTokens() {
        return activeRegistry.getQuarantinedTokens();
    }

    public List<InstrumentMasterVersion> getRetainedMasterVersions() {
        return versionRegistry.getAllRetainedVersions();
    }
}