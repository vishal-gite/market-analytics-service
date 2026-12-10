package com.marketanalytics.instrument.service;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient.MasterCatalogSnapshot;
import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.client.MarketDataInstrumentClient;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.registry.InstrumentRegistry;
import com.marketanalytics.instrument.registry.InstrumentVersionRegistry;
import com.marketanalytics.instrument.validation.InstrumentMetadataValidator;
import com.marketanalytics.instrument.validation.InstrumentMetadataValidator.ValidationResult;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Manages the lifecycle of the Instrument Registry:
 * - Startup bootstrap from Service 1
 * - Pre-open daily refresh (08:50 IST)
 * - Periodic version-change detection and atomic hot-swap
 * - Historical version retention in InstrumentVersionRegistry
 */
@Service
public class InstrumentRefreshService {

    private static final Logger log = LoggerFactory.getLogger(InstrumentRefreshService.class);

    private final MarketDataInstrumentClient instrumentClient;
    private final InstrumentMasterSnapshotClient snapshotClient;
    private final InstrumentMetadataValidator validator;
    private final InstrumentRegistry activeRegistry;
    private final InstrumentVersionRegistry versionRegistry;
    private final boolean bootstrapOnStartup;
    private final InstrumentBootstrapRetryPolicy bootstrapRetryPolicy;
    private final AtomicBoolean refreshInProgress = new AtomicBoolean(false);

    public InstrumentRefreshService(
            MarketDataInstrumentClient instrumentClient,
            InstrumentMasterSnapshotClient snapshotClient,
            InstrumentMetadataValidator validator,
            InstrumentRegistry activeRegistry,
            InstrumentVersionRegistry versionRegistry,
            @Value("${analytics.instrument.bootstrap-on-startup:true}") boolean bootstrapOnStartup,
            @Value("${analytics.instrument.bootstrap-retry-initial-ms:5000}") long retryInitialMs,
            @Value("${analytics.instrument.bootstrap-retry-max-ms:300000}") long retryMaxMs
    ) {
        this.instrumentClient = instrumentClient;
        this.snapshotClient = snapshotClient;
        this.validator = validator;
        this.activeRegistry = activeRegistry;
        this.versionRegistry = versionRegistry;
        this.bootstrapOnStartup = bootstrapOnStartup;
        this.bootstrapRetryPolicy = new InstrumentBootstrapRetryPolicy(retryInitialMs, retryMaxMs);
    }

    public record RefreshOutcome(
            boolean refreshed,
            UUID activeVersionId,
            int validInstrumentsLoaded,
            int rejectedInstrumentsCount,
            String message
    ) {}

    @PostConstruct
    public void bootstrapOnStartup() {
        if (!bootstrapOnStartup) {
            log.info("Instrument Master startup bootstrap is disabled via configuration.");
            return;
        }
        log.info("Starting Module 2 Instrument Master bootstrap from Service 1...");
        RefreshOutcome outcome = forceRefreshCatalog();
        recordBootstrapOutcome(outcome, "Initial");
    }

    /**
     * Daily pre-market refresh at 08:50:00 IST (Monday to Friday) before NSE 09:00 pre-open.
     */
    @Scheduled(cron = "${analytics.instrument.daily-refresh-cron:0 50 8 * * MON-FRI}", zone = "Asia/Kolkata")
    public void scheduledDailyPreOpenRefresh() {
        log.info("Executing scheduled pre-open Instrument Master refresh...");
        forceRefreshCatalog();
    }

    /**
     * Lightweight poll every 5 minutes to detect if Service 1 activated a new Instrument Master versionId.
     */
    @Scheduled(fixedDelayString = "${analytics.instrument.version-poll-interval-ms:300000}")
    public void pollForMasterVersionChange() {
        UUID localVersionId = activeRegistry.getActiveMasterVersion()
                .map(InstrumentMasterVersion::versionId)
                .orElse(null);
        if (localVersionId == null) {
            return;
        }

        Optional<InstrumentMasterVersion> upstreamVersionOpt = instrumentClient.fetchActiveMasterVersion();
        if (upstreamVersionOpt.isEmpty()) {
            return;
        }

        UUID upstreamVersionId = upstreamVersionOpt.get().versionId();
        if (!upstreamVersionId.equals(localVersionId)) {
            log.info("Detected new upstream Instrument Master version [upstream={}, local={}]. Triggering catalog refresh...",
                    upstreamVersionId, localVersionId);
            forceRefreshCatalog();
        }
    }

    @Scheduled(fixedDelayString = "${analytics.instrument.bootstrap-retry-poll-ms:1000}")
    public void retryBootstrapUntilMasterIsLoaded() {
        if (!bootstrapOnStartup || activeRegistry.getActiveMasterVersion().isPresent()) {
            return;
        }

        java.time.Instant now = java.time.Instant.now();
        if (!bootstrapRetryPolicy.isDue(now)) {
            return;
        }

        log.warn("Retrying Instrument Master bootstrap; no valid catalog is currently active");
        recordBootstrapOutcome(forceRefreshCatalog(), "Retry");
    }

    private void recordBootstrapOutcome(RefreshOutcome outcome, String attemptType) {
        if (outcome.refreshed()) {
            bootstrapRetryPolicy.reset();
            return;
        }

        long retryDelayMs = bootstrapRetryPolicy.scheduleNext(java.time.Instant.now());
        log.warn("{} Instrument Master bootstrap incomplete: {}. Next retry in {} ms.",
                attemptType, outcome.message(), retryDelayMs);
    }

    public RefreshOutcome forceRefreshCatalog() {
        if (!refreshInProgress.compareAndSet(false, true)) {
            return new RefreshOutcome(false, null, 0, 0, "Refresh already in progress");
        }

        try {
            Optional<MasterCatalogSnapshot> snapshotOpt = snapshotClient.downloadCompleteActiveSnapshot();
            if (snapshotOpt.isEmpty()) {
                return new RefreshOutcome(false, null, 0, 0, "No snapshot returned from Service 1");
            }

            MasterCatalogSnapshot snapshot = snapshotOpt.get();
            InstrumentMasterVersion version = snapshot.masterVersion();

            ValidationResult versionValidation = validator.validateMasterVersion(version);
            if (!versionValidation.valid()) {
                String msg = "Rejected invalid master version " + version.versionId() + ": " + versionValidation.violations();
                log.error(msg);
                return new RefreshOutcome(false, version.versionId(), 0, 0, msg);
            }

            LocalDate todayIst = LocalDate.now(MarketDataCalendarClient.IST_ZONE);
            List<AnalyticsInstrument> validInstruments = new ArrayList<>(snapshot.instruments().size());
            int rejectedCount = 0;

            for (AnalyticsInstrument candidate : snapshot.instruments()) {
                ValidationResult result = validator.validateInstrument(candidate, todayIst);
                if (result.valid()) {
                    validInstruments.add(candidate);
                } else {
                    rejectedCount++;
                    log.warn("Rejected invalid instrument token={} symbol={} during master load: {}",
                            candidate.instrumentToken(), candidate.tradingSymbol(), result.violations());
                }
            }

            List<String> underlyingsWithoutValidOptions = snapshotClient.configuredUnderlyings().stream()
                    .filter(underlying -> {
                        List<OptionContractMetadata> options = validInstruments.stream()
                            .filter(OptionContractMetadata.class::isInstance)
                            .map(OptionContractMetadata.class::cast)
                            .filter(option -> option.underlyingSymbol().equals(underlying))
                            .toList();
                        return options.stream().noneMatch(OptionContractMetadata::isCall)
                                || options.stream().noneMatch(OptionContractMetadata::isPut);
                    })
                    .toList();
            if (!underlyingsWithoutValidOptions.isEmpty()) {
                String msg = "Aborted catalog swap: no valid, non-expired option contracts for "
                        + underlyingsWithoutValidOptions + " in version " + version.versionId();
                log.error(msg);
                return new RefreshOutcome(false, version.versionId(), 0, rejectedCount, msg);
            }

            if (validInstruments.isEmpty()) {
                String msg = "Aborted catalog swap: 0 valid instruments in version " + version.versionId();
                log.error(msg);
                return new RefreshOutcome(false, version.versionId(), 0, rejectedCount, msg);
            }

            // 1. Retain in multi-version registry for historical replay & token-reuse detection
            versionRegistry.recordVersionSnapshot(version, validInstruments);

            // 2. Atomically swap active catalog in O(1) memory registry
            activeRegistry.replaceActiveCatalog(version, validInstruments);

            String summary = String.format("Successfully activated master version %s (loaded=%d, rejected=%d)",
                    version.versionId(), validInstruments.size(), rejectedCount);
            log.info(summary);
            return new RefreshOutcome(true, version.versionId(), validInstruments.size(), rejectedCount, summary);

        } catch (Exception e) {
            log.error("Unexpected error while refreshing Instrument Master catalog", e);
            return new RefreshOutcome(false, null, 0, 0, "Exception: " + e.getMessage());
        } finally {
            refreshInProgress.set(false);
        }
    }
}