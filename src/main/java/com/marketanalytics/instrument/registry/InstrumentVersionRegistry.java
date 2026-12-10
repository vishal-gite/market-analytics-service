package com.marketanalytics.instrument.registry;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Multi-version historical instrument registry.
 * Retains prior Instrument Master snapshots for historical replay and detects numeric token reuse across versions.
 */
@Component
public class InstrumentVersionRegistry {

    private static final Logger log = LoggerFactory.getLogger(InstrumentVersionRegistry.class);

    public record VersionedCatalog(
            InstrumentMasterVersion version,
            Map<Long, AnalyticsInstrument> byToken,
            Map<String, AnalyticsInstrument> byDerivativeKey
    ) {}

    private final ConcurrentHashMap<UUID, VersionedCatalog> catalogsByVersionId = new ConcurrentHashMap<>();
    private final NavigableMap<Instant, UUID> activationTimeline = Collections.synchronizedNavigableMap(new TreeMap<>());
    private final ConcurrentHashMap<Long, List<AnalyticsInstrument>> tokenHistoryIndex = new ConcurrentHashMap<>();

    public synchronized void recordVersionSnapshot(
            InstrumentMasterVersion version,
            Collection<AnalyticsInstrument> instruments
    ) {
        Objects.requireNonNull(version, "version cannot be null");
        Objects.requireNonNull(instruments, "instruments cannot be null");

        Map<Long, AnalyticsInstrument> byToken = new HashMap<>(instruments.size() * 2);
        Map<String, AnalyticsInstrument> byDerivativeKey = new HashMap<>(instruments.size() * 2);

        for (AnalyticsInstrument inst : instruments) {
            byToken.put(inst.instrumentToken(), inst);
            byDerivativeKey.put(inst.identity().canonicalDerivativeKey(), inst);

            tokenHistoryIndex.compute(inst.instrumentToken(), (token, history) -> {
                List<AnalyticsInstrument> updated = history == null ? new ArrayList<>() : new ArrayList<>(history);
                boolean alreadyRecordedForVersion = updated.stream()
                        .anyMatch(existing -> existing.masterVersionId().equals(version.versionId()));
                if (!alreadyRecordedForVersion) {
                    updated.add(inst);
                }
                return Collections.unmodifiableList(updated);
            });
        }

        VersionedCatalog catalog = new VersionedCatalog(
                version,
                Map.copyOf(byToken),
                Map.copyOf(byDerivativeKey)
        );

        catalogsByVersionId.put(version.versionId(), catalog);
        Instant effectiveActivation = version.activatedAt() != null ? version.activatedAt() : version.createdAt();
        if (effectiveActivation != null) {
            activationTimeline.put(effectiveActivation, version.versionId());
        }

        log.info("Recorded InstrumentMasterVersion [{}] in historical version registry (total retained versions={})",
                version.versionId(), catalogsByVersionId.size());
    }

    public Optional<InstrumentMasterVersion> findVersion(UUID versionId) {
        if (versionId == null) {
            return Optional.empty();
        }
        VersionedCatalog catalog = catalogsByVersionId.get(versionId);
        return catalog != null ? Optional.of(catalog.version()) : Optional.empty();
    }

    public Optional<AnalyticsInstrument> findByTokenAndVersion(long instrumentToken, UUID versionId) {
        if (versionId == null) {
            return Optional.empty();
        }
        VersionedCatalog catalog = catalogsByVersionId.get(versionId);
        if (catalog == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(catalog.byToken().get(instrumentToken));
    }

    /**
     * Resolves the instrument metadata that was active at a specific historical timestamp.
     */
    public Optional<AnalyticsInstrument> findByTokenAtTimestamp(long instrumentToken, Instant observationTimestamp) {
        if (observationTimestamp == null) {
            return Optional.empty();
        }
        Map.Entry<Instant, UUID> floorEntry = activationTimeline.floorEntry(observationTimestamp);
        if (floorEntry != null) {
            Optional<AnalyticsInstrument> match = findByTokenAndVersion(instrumentToken, floorEntry.getValue());
            if (match.isPresent()) {
                return match;
            }
        }
        // Fallback: if only one distinct contract has ever used this token, return it safely
        List<AnalyticsInstrument> history = tokenHistoryIndex.getOrDefault(instrumentToken, List.of());
        if (history.size() == 1) {
            return Optional.of(history.getFirst());
        }
        return Optional.empty();
    }

    /**
     * Detects whether a numeric instrumentToken has been reassigned to a different underlying/expiry/strike
     * across retained Instrument Master versions.
     */
    public boolean hasTokenReuseAmbiguity(long instrumentToken) {
        List<AnalyticsInstrument> history = tokenHistoryIndex.get(instrumentToken);
        if (history == null || history.size() <= 1) {
            return false;
        }
        Set<String> distinctContracts = new LinkedHashSet<>();
        for (AnalyticsInstrument inst : history) {
            distinctContracts.add(inst.identity().canonicalDerivativeKey());
        }
        return distinctContracts.size() > 1;
    }

    public List<AnalyticsInstrument> getTokenVersionHistory(long instrumentToken) {
        return tokenHistoryIndex.getOrDefault(instrumentToken, List.of());
    }

    public List<InstrumentMasterVersion> getAllRetainedVersions() {
        return catalogsByVersionId.values().stream()
                .map(VersionedCatalog::version)
                .sorted(Comparator.comparingLong(InstrumentMasterVersion::versionNumber).reversed())
                .toList();
    }
}