package com.marketanalytics.optionchain.builder;

import com.marketanalytics.instrument.model.InstrumentMasterVersion;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.optionchain.builder.StrikePairingService.PairedChainResult;
import com.marketanalytics.optionchain.maxpain.MaxPainCalculator;
import com.marketanalytics.optionchain.maxpain.MaxPainResult;
import com.marketanalytics.optionchain.model.ChainCompleteness;
import com.marketanalytics.optionchain.model.ExpiryAnalytics;
import com.marketanalytics.optionchain.model.OpenInterestAnalytics;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.openinterest.OiChangeCalculator.ContractHistoricalStatePoint;
import com.marketanalytics.optionchain.openinterest.OiDistributionAnalyzer;
import com.marketanalytics.optionchain.openinterest.OiDistributionAnalyzer.OiDistributionBundle;
import com.marketanalytics.optionchain.pcr.PcrCalculator;
import com.marketanalytics.optionchain.pcr.PcrCalculator.PcrSuiteResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Coordinates StrikePairingService, OiDistributionAnalyzer, PcrCalculator, and MaxPainCalculator
 * to construct a fully populated OptionChainSnapshot from a SynchronizedMarketSnapshot.
 */
@Component
public class OptionChainSnapshotBuilder {

    private final StrikePairingService strikePairingService;
    private final OiDistributionAnalyzer oiDistributionAnalyzer;
    private final PcrCalculator pcrCalculator;
    private final MaxPainCalculator maxPainCalculator;
    private final InstrumentRegistryService instrumentRegistryService;

    public OptionChainSnapshotBuilder(
            StrikePairingService strikePairingService,
            OiDistributionAnalyzer oiDistributionAnalyzer,
            PcrCalculator pcrCalculator,
            MaxPainCalculator maxPainCalculator,
            InstrumentRegistryService instrumentRegistryService
    ) {
        this.strikePairingService = strikePairingService;
        this.oiDistributionAnalyzer = oiDistributionAnalyzer;
        this.pcrCalculator = pcrCalculator;
        this.maxPainCalculator = maxPainCalculator;
        this.instrumentRegistryService = instrumentRegistryService;
    }

    public OptionChainSnapshot buildSnapshot(
            SynchronizedMarketSnapshot syncedSnapshot,
            VolatilitySurface optionalVolatilitySurface,
            Map<Long, ContractHistoricalStatePoint> priorSnapshotByToken,
            Map<Long, ContractHistoricalStatePoint> history15mByToken,
            Map<Long, ContractHistoricalStatePoint> history30mByToken,
            BigDecimal prior15mCallCenterStrike,
            BigDecimal prior15mPutCenterStrike
    ) {
        String underlying = syncedSnapshot.underlyingSymbol();
        LocalDate expiry = syncedSnapshot.targetExpiryDate();
        BigDecimal spotPrice = syncedSnapshot.underlyingSpotPrice()
                .orElseThrow(() -> new IllegalArgumentException("SynchronizedMarketSnapshot is missing underlying spotPrice"));
        BigDecimal forwardPrice = syncedSnapshot.primaryFuturesState() != null
                ? syncedSnapshot.primaryFuturesState().lastPrice()
                : spotPrice;

        Instant marketAsOf = syncedSnapshot.marketAsOfTimestamp();
        double timeToExpiryYears = instrumentRegistryService.computeTimeToExpiryInYears(expiry, marketAsOf, 365);

        int lotSize = resolveChainLotSize(syncedSnapshot);
        UUID masterVersionId = instrumentRegistryService.getActiveMasterVersion()
                .map(InstrumentMasterVersion::versionId)
                .orElse(null);

        // 1. Pair listed strikes and evaluate completeness
        PairedChainResult pairedResult = strikePairingService.pairAndEvaluateChain(
                spotPrice,
                syncedSnapshot.alignedOptionChain(),
                optionalVolatilitySurface,
                priorSnapshotByToken,
                history15mByToken,
                history30mByToken,
                marketAsOf
        );

        BigDecimal atmStrike = pairedResult.atmStrikePrice();
        ChainCompleteness completeness = pairedResult.completeness();

        // 2. Analyze OI distribution, concentration, and per-strike shares
        OiDistributionBundle oiBundle = oiDistributionAnalyzer.analyzeDistribution(
                pairedResult.pairedStrikes(),
                atmStrike,
                prior15mCallCenterStrike,
                prior15mPutCenterStrike
        );

        List<StrikeAnalytics> enrichedStrikes = oiBundle.enrichedStrikes();
        OpenInterestAnalytics oiAnalytics = oiBundle.openInterestAnalytics();

        // 3. Compute all PCR variants (Overall, Near-ATM, OTM, ITM, Volume, Rolling Volume, OI Change Ratio)
        PcrSuiteResult pcrSuite = pcrCalculator.calculateAll(enrichedStrikes);

        // 4. Compute Max Pain settlement payoff curve
        MaxPainResult maxPainResult = maxPainCalculator.calculateMaxPain(
                underlying,
                expiry,
                spotPrice,
                lotSize,
                enrichedStrikes,
                marketAsOf
        );

        // 5. Extract ATM IVs if VolatilitySurface was provided
        Double atmCallIv = optionalVolatilitySurface != null ? optionalVolatilitySurface.atmCallIv() : null;
        Double atmPutIv = optionalVolatilitySurface != null ? optionalVolatilitySurface.atmPutIv() : null;
        Double atmCompositeIv = optionalVolatilitySurface != null ? optionalVolatilitySurface.atmCompositeIv() : null;

        List<String> qualityFlags = new ArrayList<>(completeness.completenessFlags());
        qualityFlags.addAll(maxPainResult.qualityFlags());

        Instant calculatedAt = Instant.now();

        ExpiryAnalytics expiryAnalytics = new ExpiryAnalytics(
                underlying,
                expiry,
                spotPrice,
                forwardPrice,
                timeToExpiryYears,
                lotSize,
                atmStrike,
                atmCallIv,
                atmPutIv,
                atmCompositeIv,
                oiAnalytics.totalCallOpenInterest(),
                oiAnalytics.totalPutOpenInterest(),
                pcrSuite.oiPcr().overallOiPcr(),
                pcrSuite.oiPcr().nearAtmOiPcr(),
                pcrSuite.oiPcr().otmOiPcr(),
                pcrSuite.oiPcr().itmOiPcr(),
                pcrSuite.volumePcr().overallVolumePcr(),
                pcrSuite.volumePcr().nearAtmVolumePcr(),
                pcrSuite.volumePcr().otmVolumePcr(),
                pcrSuite.volumePcr().itmVolumePcr(),
                pcrSuite.volumePcr().rollingIntervalVolumePcr(),
                pcrSuite.oiPcr().oiChangeRatioRecent(),
                pcrSuite.oiPcr().oiChangeRatio15m(),
                pcrSuite.oiPcr().oiChangeRatio30m(),
                maxPainResult.maxPainStrike(),
                maxPainResult,
                oiAnalytics,
                completeness,
                marketAsOf,
                calculatedAt,
                qualityFlags
        );

        return new OptionChainSnapshot(
                UUID.randomUUID(),
                underlying,
                expiry,
                masterVersionId,
                spotPrice,
                forwardPrice,
                expiryAnalytics,
                enrichedStrikes,
                completeness,
                syncedSnapshot.extractSourceEventIds(),
                marketAsOf,
                syncedSnapshot.sourceEventTimestamp(),
                syncedSnapshot.sourceReceivedTimestamp(),
                calculatedAt,
                null
        );
    }

    private int resolveChainLotSize(SynchronizedMarketSnapshot syncedSnapshot) {
        for (var pair : syncedSnapshot.alignedOptionChain()) {
            if (pair.callContract() != null && pair.callContract().lotSize() > 0) {
                return pair.callContract().lotSize();
            }
            if (pair.putContract() != null && pair.putContract().lotSize() > 0) {
                return pair.putContract().lotSize();
            }
        }
        return 1;
    }
}