package com.marketanalytics.instrument.resolver;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.registry.InstrumentRegistry;
import com.marketanalytics.instrument.registry.InstrumentVersionRegistry;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.UUID;

/**
 * High-speed, time-aware and version-aware resolver for translating incoming instrument tokens
 * and option chain coordinates into validated AnalyticsInstrument metadata.
 */
@Component
public class AnalyticsInstrumentResolver {

    public enum ResolutionStatus {
        RESOLVED_ACTIVE,
        RESOLVED_HISTORICAL_VERSION,
        AMBIGUOUS_TOKEN_REUSE,
        UNKNOWN_QUARANTINED
    }

    public record InstrumentResolutionResult(
            long instrumentToken,
            ResolutionStatus status,
            AnalyticsInstrument instrument,
            String diagnosticMessage
    ) {
        public boolean isResolved() {
            return (status == ResolutionStatus.RESOLVED_ACTIVE || status == ResolutionStatus.RESOLVED_HISTORICAL_VERSION)
                    && instrument != null;
        }
    }

    private final InstrumentRegistry activeRegistry;
    private final InstrumentVersionRegistry versionRegistry;
    private final ContractIdentityResolver identityResolver;

    public AnalyticsInstrumentResolver(
            InstrumentRegistry activeRegistry,
            InstrumentVersionRegistry versionRegistry,
            ContractIdentityResolver identityResolver
    ) {
        this.activeRegistry = activeRegistry;
        this.versionRegistry = versionRegistry;
        this.identityResolver = identityResolver;
    }

    /**
     * Resolves a live incoming tick token against the active master catalog.
     * Unknown tokens are immediately quarantined without making blocking HTTP calls.
     */
    public InstrumentResolutionResult resolveLiveToken(long instrumentToken) {
        Optional<AnalyticsInstrument> activeMatch = activeRegistry.findByToken(instrumentToken);
        if (activeMatch.isPresent()) {
            return new InstrumentResolutionResult(
                    instrumentToken,
                    ResolutionStatus.RESOLVED_ACTIVE,
                    activeMatch.get(),
                    "Resolved from active Instrument Master"
            );
        }

        activeRegistry.quarantineUnknownToken(instrumentToken, "Token absent from active Instrument Master during live ingestion");
        return new InstrumentResolutionResult(
                instrumentToken,
                ResolutionStatus.UNKNOWN_QUARANTINED,
                null,
                "Unrecognized instrumentToken quarantined: " + instrumentToken
        );
    }

    /**
     * Resolves a token for historical bootstrap/replay using either an explicit masterVersionId
     * or the observation's exchange timestamp, guarding against token reuse ambiguity.
     */
    public InstrumentResolutionResult resolveHistoricalToken(
            long instrumentToken,
            UUID masterVersionId,
            Instant observationTimestamp
    ) {
        // 1. Exact version match if versionId is provided
        if (masterVersionId != null) {
            Optional<AnalyticsInstrument> byVersion = versionRegistry.findByTokenAndVersion(instrumentToken, masterVersionId);
            if (byVersion.isPresent()) {
                return new InstrumentResolutionResult(
                        instrumentToken,
                        ResolutionStatus.RESOLVED_HISTORICAL_VERSION,
                        byVersion.get(),
                        "Resolved via explicit masterVersionId=" + masterVersionId
                );
            }
        }

        // 2. Check if this token was reused across different derivative contracts
        if (versionRegistry.hasTokenReuseAmbiguity(instrumentToken) && observationTimestamp == null && masterVersionId == null) {
            return new InstrumentResolutionResult(
                    instrumentToken,
                    ResolutionStatus.AMBIGUOUS_TOKEN_REUSE,
                    null,
                    "Token " + instrumentToken + " maps to multiple distinct derivative contracts across master versions; masterVersionId or timestamp required"
            );
        }

        // 3. Timestamp-based version lookup
        if (observationTimestamp != null) {
            Optional<AnalyticsInstrument> byTime = versionRegistry.findByTokenAtTimestamp(instrumentToken, observationTimestamp);
            if (byTime.isPresent()) {
                return new InstrumentResolutionResult(
                        instrumentToken,
                        ResolutionStatus.RESOLVED_HISTORICAL_VERSION,
                        byTime.get(),
                        "Resolved via historical timestamp=" + observationTimestamp
                );
            }
        }

        // 4. Fallback to active registry ONLY if there is no token reuse conflict
        if (!versionRegistry.hasTokenReuseAmbiguity(instrumentToken)) {
            Optional<AnalyticsInstrument> activeMatch = activeRegistry.findByToken(instrumentToken);
            if (activeMatch.isPresent()) {
                return new InstrumentResolutionResult(
                        instrumentToken,
                        ResolutionStatus.RESOLVED_ACTIVE,
                        activeMatch.get(),
                        "Resolved via active registry fallback (no token reuse ambiguity)"
                );
            }
        }

        activeRegistry.quarantineUnknownToken(instrumentToken, "Unresolvable historical token");
        return new InstrumentResolutionResult(
                instrumentToken,
                ResolutionStatus.UNKNOWN_QUARANTINED,
                null,
                "Could not resolve historical token " + instrumentToken
        );
    }

    /**
     * Resolves the nearest listed ATM strike from the actual active Instrument Master strike set
     * (never assumes hardcoded ₹50 or ₹100 intervals).
     */
    public Optional<BigDecimal> resolveNearestListedAtmStrike(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal underlyingSpotPrice
    ) {
        if (underlyingSymbol == null || expiryDate == null || underlyingSpotPrice == null
                || underlyingSpotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.empty();
        }

        NavigableSet<BigDecimal> listedStrikes = activeRegistry.getAvailableStrikes(underlyingSymbol, expiryDate);
        if (listedStrikes.isEmpty()) {
            return Optional.empty();
        }

        BigDecimal floor = listedStrikes.floor(underlyingSpotPrice);
        BigDecimal ceiling = listedStrikes.ceiling(underlyingSpotPrice);

        if (floor == null) {
            return Optional.ofNullable(ceiling);
        }
        if (ceiling == null) {
            return Optional.of(floor);
        }

        BigDecimal diffFloor = underlyingSpotPrice.subtract(floor).abs();
        BigDecimal diffCeiling = ceiling.subtract(underlyingSpotPrice).abs();
        return diffFloor.compareTo(diffCeiling) <= 0 ? Optional.of(floor) : Optional.of(ceiling);
    }

    /**
     * Resolves the nearest upcoming option expiry on or after the reference date from the active master.
     */
    public Optional<LocalDate> resolveNearestOptionExpiry(String underlyingSymbol, LocalDate valuationDate) {
        String norm = identityResolver.resolveCanonicalUnderlyingSymbol(underlyingSymbol);
        LocalDate refDate = valuationDate != null ? valuationDate : LocalDate.now();
        return activeRegistry.getOptionExpiries(norm).stream()
                .filter(exp -> !exp.isBefore(refDate))
                .findFirst();
    }

    /**
     * Resolves Near, Next, and Far futures contracts for an underlying on or after valuationDate.
     */
    public List<FuturesContractMetadata> resolveActiveFuturesCurve(String underlyingSymbol, LocalDate valuationDate) {
        String norm = identityResolver.resolveCanonicalUnderlyingSymbol(underlyingSymbol);
        LocalDate refDate = valuationDate != null ? valuationDate : LocalDate.now();
        return activeRegistry.findFuturesByUnderlying(norm).stream()
                .filter(fut -> !fut.expiryDate().isBefore(refDate))
                .toList();
    }

    public Optional<UnderlyingMetadata> resolveUnderlyingForDerivative(AnalyticsInstrument derivative) {
        if (derivative == null) {
            return Optional.empty();
        }
        return activeRegistry.findUnderlying(derivative.underlyingSymbol());
    }
}