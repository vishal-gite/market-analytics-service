package com.marketanalytics.publishing.service;

import com.marketanalytics.api.model.OptionAnalyticsProcessingResult;
import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.greeks.service.GreeksCalculationService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.quality.service.AnalyticsQualityService;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;

@Service
public class OptionAnalyticsProcessingService {

    private final MarketSnapshotBuilder snapshotBuilder;
    private final MarketStateService marketStateService;
    private final OptionPricingService pricingService;
    private final GreeksCalculationService greeksService;
    private final AnalyticsQualityService qualityService;
    private final AnalyticsPublicationFacade publicationFacade;

    public OptionAnalyticsProcessingService(
            MarketSnapshotBuilder snapshotBuilder,
            MarketStateService marketStateService,
            OptionPricingService pricingService,
            GreeksCalculationService greeksService,
            AnalyticsQualityService qualityService,
            AnalyticsPublicationFacade publicationFacade
    ) {
        this.snapshotBuilder = snapshotBuilder;
        this.marketStateService = marketStateService;
        this.pricingService = pricingService;
        this.greeksService = greeksService;
        this.qualityService = qualityService;
        this.publicationFacade = publicationFacade;
    }

    public OptionAnalyticsProcessingResult processOption(long instrumentToken, Instant valuationTimestamp) {
        Instant valuationTime = valuationTimestamp != null ? valuationTimestamp : Instant.now();
        SynchronizationResult synchronization =
                snapshotBuilder.buildOptionPricingSnapshot(instrumentToken, valuationTime);
        if (!synchronization.isUsableForCalculation()) {
            return unavailable(instrumentToken, synchronization);
        }

        SynchronizedMarketSnapshot snapshot = synchronization.snapshot();
        OptionMarketState optionState = marketStateService.getOptionStateByToken(instrumentToken).orElse(null);
        Optional<PricingInput> inputOptional = pricingService.buildPricingInput(snapshot, instrumentToken);
        if (optionState == null || inputOptional.isEmpty()) {
            return new OptionAnalyticsProcessingResult(
                    instrumentToken,
                    false,
                    synchronization.status(),
                    snapshot.marketAsOfTimestamp(),
                    null,
                    null,
                    false,
                    null,
                    null,
                    false,
                    pricingService.getPricingInputUnavailableDiagnostic(snapshot, optionState)
            );
        }

        PricingInput input = inputOptional.get();
        Optional<PricingResult> pricingOptional = pricingService.computeOptionPricing(snapshot, instrumentToken);
        if (pricingOptional.isEmpty()) {
            return new OptionAnalyticsProcessingResult(
                    instrumentToken,
                    false,
                    synchronization.status(),
                    snapshot.marketAsOfTimestamp(),
                    null,
                    null,
                    false,
                    null,
                    null,
                    false,
                    "Option pricing could not be calculated from the synchronized snapshot"
            );
        }

        PricingResult pricing = pricingOptional.get();
        MetricQualityResult pricingQuality = qualityService.evaluatePricing(
                input,
                pricing.hasValidIv(),
                pricing.modelType()
        );
        boolean pricingPublished = publicationFacade.publishPricing(
                pricing,
                input,
                pricingQuality,
                snapshot,
                optionState.identity()
        );

        GreeksCalculationResult greeks = null;
        MetricQualityResult greeksQuality = null;
        boolean greeksPublished = false;
        if (pricingQuality.isUsable() && pricing.boundsValid() && pricing.hasValidIv()) {
            greeks = greeksService.calculateFromSnapshotAndPricing(snapshot, pricing);
            greeksQuality = qualityService.evaluateGreeks(greeks);
            greeksPublished = publicationFacade.publishGreeks(
                    greeks,
                    greeksQuality,
                    snapshot,
                    optionState.identity()
            );
        }

        String diagnostic = pricingPublished
                ? (greeksPublished
                    ? "Pricing and Greeks passed quality checks and were persisted for outbox publication"
                    : "Pricing passed quality checks; Greeks were unavailable or rejected by quality validation")
                : "Pricing failed quality validation; pricing and dependent Greeks were not persisted or published";

        return new OptionAnalyticsProcessingResult(
                instrumentToken,
                true,
                synchronization.status(),
                snapshot.marketAsOfTimestamp(),
                pricing,
                pricingQuality,
                pricingPublished,
                greeks,
                greeksQuality,
                greeksPublished,
                diagnostic
        );
    }

    private OptionAnalyticsProcessingResult unavailable(
            long instrumentToken,
            SynchronizationResult synchronization
    ) {
        return new OptionAnalyticsProcessingResult(
                instrumentToken,
                false,
                synchronization.status(),
                null,
                null,
                null,
                false,
                null,
                null,
                false,
                synchronization.diagnosticMessage()
        );
    }
}
