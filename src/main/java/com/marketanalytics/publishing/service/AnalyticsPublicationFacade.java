package com.marketanalytics.publishing.service;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.publishing.model.AnalyticsEventEnvelope;
import com.marketanalytics.publishing.model.AnalyticsEventMetadata;
import com.marketanalytics.publishing.model.AnalyticsEventType;
import com.marketanalytics.publishing.model.AnalyticsPublicationPayload;
import com.marketanalytics.publishing.model.AnalyticsSchemaVersion;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.quality.service.AnalyticsQualityService;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class AnalyticsPublicationFacade {

    private static final String MODEL_VERSION = "market-analytics-service";

    private final AnalyticsPublicationService publicationService;
    private final AnalyticsQualityService qualityService;
    private final String publisherInstanceId;

    public AnalyticsPublicationFacade(
            AnalyticsPublicationService publicationService,
            AnalyticsQualityService qualityService,
            @Value("${HOSTNAME:market-analytics-service}") String publisherInstanceId
    ) {
        this.publicationService = publicationService;
        this.qualityService = qualityService;
        this.publisherInstanceId = publisherInstanceId;
    }

    public OptionChainSnapshot publishOptionChain(OptionChainSnapshot snapshot) {
        Instant publishedAt = Instant.now();
        OptionChainSnapshot published = snapshot.withPublishedAt(publishedAt);
        MetricQualityResult quality = qualityService.evaluateOptionChainCompleteness(published.completeness());
        AnalyticsPublicationPayload<OptionChainSnapshot> payload =
                new AnalyticsPublicationPayload<>(published, quality);
        AnalyticsEventEnvelope<AnalyticsPublicationPayload<OptionChainSnapshot>> envelope =
                new AnalyticsEventEnvelope<>(
                        metadata(
                                published.snapshotId(),
                                AnalyticsEventType.OPTIONS_CHAIN_UPDATED,
                                null,
                                published.underlyingSymbol(),
                                published.marketAsOfTimestamp(),
                                published.calculatedAt(),
                                published.sourceEventIds(),
                                published.instrumentMasterVersionId() != null
                                        ? published.instrumentMasterVersionId().toString()
                                        : null
                        ),
                        payload
                );

        publicationService.publishAndPersist(
                "option-chain:" + published.underlyingSymbol() + ":" + published.expiryDate(),
                published,
                envelope
        );
        return published;
    }

    public LiquiditySnapshot publishLiquidity(LiquiditySnapshot snapshot) {
        Instant publishedAt = Instant.now();
        LiquiditySnapshot published = snapshot.withPublishedAt(publishedAt);
        MetricQualityResult quality = qualityService.evaluateLiquidity(published.quality());
        AnalyticsPublicationPayload<LiquiditySnapshot> payload =
                new AnalyticsPublicationPayload<>(published, quality);
        AnalyticsEventEnvelope<AnalyticsPublicationPayload<LiquiditySnapshot>> envelope =
                new AnalyticsEventEnvelope<>(
                        metadata(
                                published.snapshotId(),
                                AnalyticsEventType.INSTRUMENT_LIQUIDITY_UPDATED,
                                published.instrumentToken(),
                                published.underlyingSymbol(),
                                published.marketAsOfTimestamp(),
                                published.calculatedAt(),
                                published.sourceEventIds(),
                                null
                        ),
                        payload
                );

        publicationService.publishAndPersist(
                "liquidity:" + published.instrumentToken(),
                published,
                envelope
        );
        return published;
    }

    public boolean publishPricing(
            PricingResult result,
            PricingInput input,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot snapshot,
            InstrumentIdentity identity
    ) {
        if (result == null || input == null || quality == null || !quality.isUsable()
                || !result.boundsValid() || !result.hasValidIv() || !result.hasCalibratedReprice()) {
            return false;
        }
        UUID eventId = stableEventId(
                AnalyticsEventType.INSTRUMENT_PRICING_UPDATED,
                result.instrumentToken(),
                snapshot.marketAsOfTimestamp(),
                result.modelType().name()
        );
        AnalyticsPublicationPayload<PricingResult> payload =
                new AnalyticsPublicationPayload<>(result, quality, identity);
        AnalyticsEventEnvelope<AnalyticsPublicationPayload<PricingResult>> envelope =
                new AnalyticsEventEnvelope<>(
                        metadata(
                                eventId,
                                AnalyticsEventType.INSTRUMENT_PRICING_UPDATED,
                                result.instrumentToken(),
                                input.underlyingSymbol(),
                                snapshot.marketAsOfTimestamp(),
                                result.calculatedAt(),
                                snapshot.extractSourceEventIds(),
                                identity.masterVersionId().toString()
                        ),
                        payload
                );
        publicationService.publishPricing(
                result,
                input,
                identity,
                quality,
                snapshot,
                envelope
        );
        return true;
    }

    public boolean publishGreeks(
            GreeksCalculationResult result,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot snapshot,
            InstrumentIdentity identity
    ) {
        if (result == null || !result.isValid() || quality == null || !quality.isUsable()) {
            return false;
        }
        UUID eventId = stableEventId(
                AnalyticsEventType.INSTRUMENT_GREEKS_UPDATED,
                result.instrumentToken(),
                snapshot.marketAsOfTimestamp(),
                result.input().pricingModelType().name()
        );
        AnalyticsPublicationPayload<GreeksCalculationResult> payload =
                new AnalyticsPublicationPayload<>(result, quality, identity);
        AnalyticsEventEnvelope<AnalyticsPublicationPayload<GreeksCalculationResult>> envelope =
                new AnalyticsEventEnvelope<>(
                        metadata(
                                eventId,
                                AnalyticsEventType.INSTRUMENT_GREEKS_UPDATED,
                                result.instrumentToken(),
                                result.input().underlyingSymbol(),
                                snapshot.marketAsOfTimestamp(),
                                result.calculatedAt(),
                                snapshot.extractSourceEventIds(),
                                identity.masterVersionId().toString()
                        ),
                        payload
                );
        publicationService.publishGreeks(
                result,
                identity,
                quality,
                snapshot,
                envelope
        );
        return true;
    }

    private AnalyticsEventMetadata metadata(
            UUID eventId,
            AnalyticsEventType eventType,
            Long instrumentToken,
            String underlyingSymbol,
            Instant marketAsOf,
            Instant calculatedAt,
            java.util.List<UUID> sourceEventIds,
            String instrumentMasterVersion
    ) {
        return new AnalyticsEventMetadata(
                eventId,
                eventType,
                AnalyticsSchemaVersion.CURRENT,
                stableRunId(eventId),
                instrumentToken,
                underlyingSymbol,
                marketAsOf,
                calculatedAt,
                sourceEventIds,
                instrumentMasterVersion,
                MODEL_VERSION,
                null,
                publisherInstanceId
        );
    }

    private UUID stableEventId(
            AnalyticsEventType eventType,
            long instrumentToken,
            Instant marketAsOf,
            String modelVersion
    ) {
        String identity = eventType + ":" + instrumentToken + ":" + marketAsOf + ":" + modelVersion;
        return UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8));
    }

    private UUID stableRunId(UUID eventId) {
        return UUID.nameUUIDFromBytes(("analytics-run:" + eventId).getBytes(StandardCharsets.UTF_8));
    }
}
