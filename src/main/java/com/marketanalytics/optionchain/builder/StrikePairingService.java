package com.marketanalytics.optionchain.builder;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.optionchain.model.ChainCompleteness;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.LegMetrics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import com.marketanalytics.optionchain.openinterest.OiChangeCalculator;
import com.marketanalytics.optionchain.openinterest.OiChangeCalculator.ContractHistoricalStatePoint;
import com.marketanalytics.optionchain.openinterest.OiChangeCalculator.OiChangeMetrics;
import com.marketanalytics.optionchain.pcr.PcrCalculator;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.AlignedStrikePair;
import com.marketanalytics.volatility.model.VolatilitySmilePoint;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Pairs Call (CE) and Put (PE) contracts strictly from the active Instrument Master strike list,
 * classifies ATM / Near-ATM / ITM / OTM moneyness, and evaluates ChainCompleteness.
 */
@Service
public class StrikePairingService {

    public record PairedChainResult(
            BigDecimal atmStrikePrice,
            List<StrikeAnalytics> pairedStrikes,
            ChainCompleteness completeness
    ) {}

    private final OiChangeCalculator oiChangeCalculator;
    private final PcrCalculator pcrCalculator;
    private final double nearAtmMoneynessBandRatio;
    private final double minValidPairCoverageThreshold;

    public StrikePairingService(
            OiChangeCalculator oiChangeCalculator,
            PcrCalculator pcrCalculator,
            @Value("${analytics.option-chain.near-atm-band-ratio:0.02}") double nearAtmMoneynessBandRatio,
            @Value("${analytics.option-chain.min-valid-pair-coverage:0.90}") double minValidPairCoverageThreshold
    ) {
        this.oiChangeCalculator = oiChangeCalculator;
        this.pcrCalculator = pcrCalculator;
        this.nearAtmMoneynessBandRatio = nearAtmMoneynessBandRatio > 0.0 ? nearAtmMoneynessBandRatio : 0.02;
        this.minValidPairCoverageThreshold = Math.clamp(minValidPairCoverageThreshold, 0.0, 1.0);
    }

    public PairedChainResult pairAndEvaluateChain(
            BigDecimal spotPrice,
            List<AlignedStrikePair> alignedPairs,
            VolatilitySurface optionalSurface,
            Map<Long, ContractHistoricalStatePoint> priorSnapshotByToken,
            Map<Long, ContractHistoricalStatePoint> history15mByToken,
            Map<Long, ContractHistoricalStatePoint> history30mByToken,
            Instant marketAsOfTimestamp
    ) {
        if (alignedPairs == null || alignedPairs.isEmpty() || spotPrice == null || spotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            ChainCompleteness emptyCompleteness = new ChainCompleteness(
                    0, 0, 0, 0, 0, 0, 0, 0, 0,
                    0.0, 0.0, 0.0, false, List.of(), List.of("EMPTY_OPTION_CHAIN")
            );
            return new PairedChainResult(null, List.of(), emptyCompleteness);
        }

        // 1. Identify nearest listed ATM strike from actual listed strikes (never assume ₹50/₹100 step)
        BigDecimal atmStrike = alignedPairs.stream()
                .map(AlignedStrikePair::strikePrice)
                .min(Comparator.comparing(k -> k.subtract(spotPrice).abs()))
                .orElse(null);

        double spotDouble = spotPrice.doubleValue();
        int totalListedStrikes = alignedPairs.size();
        int totalListedContracts = 0;
        int bothListedCount = 0;
        int bothLiveQuotesCount = 0;
        int bothFreshQuotesCount = 0;
        int bothValidOiCount = 0;
        int missingContractCount = 0;
        int missingOrStaleQuoteCount = 0;
        int missingOiContractCount = 0;

        List<BigDecimal> incompleteStrikes = new ArrayList<>();
        List<StrikeAnalytics> pairedStrikes = new ArrayList<>(totalListedStrikes);

        for (AlignedStrikePair pair : alignedPairs) {
            BigDecimal strike = pair.strikePrice().stripTrailingZeros();
            OptionContractMetadata ceContract = pair.callContract();
            OptionContractMetadata peContract = pair.putContract();
            OptionMarketState ceState = pair.callState();
            OptionMarketState peState = pair.putState();

            if (ceContract != null) totalListedContracts++;
            else missingContractCount++;

            if (peContract != null) totalListedContracts++;
            else missingContractCount++;

            boolean bothListed = ceContract != null && peContract != null;
            if (bothListed) {
                bothListedCount++;
            }

            if (ceContract != null && (ceState == null || !pair.callQuoteFresh())) {
                missingOrStaleQuoteCount++;
            }
            if (peContract != null && (peState == null || !pair.putQuoteFresh())) {
                missingOrStaleQuoteCount++;
            }

            VolatilitySmilePoint smilePoint = optionalSurface != null
                    ? optionalSurface.findPointByStrike(strike).orElse(null)
                    : null;

            LegMetrics callLeg = buildLegMetrics(
                    ceContract,
                    ceState,
                    pair.callQuoteFresh(),
                    smilePoint != null ? smilePoint.callImpliedVolatility() : null,
                    smilePoint != null ? smilePoint.callDelta() : null,
                    priorSnapshotByToken,
                    history15mByToken,
                    history30mByToken
            );

            LegMetrics putLeg = buildLegMetrics(
                    peContract,
                    peState,
                    pair.putQuoteFresh(),
                    smilePoint != null ? smilePoint.putImpliedVolatility() : null,
                    smilePoint != null ? smilePoint.putDelta() : null,
                    priorSnapshotByToken,
                    history15mByToken,
                    history30mByToken
            );

            if (ceContract != null && !callLeg.hasValidOi()) {
                missingOiContractCount++;
            }
            if (peContract != null && !putLeg.hasValidOi()) {
                missingOiContractCount++;
            }

            boolean bothQuotesPresent = bothListed && callLeg.liveQuotePresent() && putLeg.liveQuotePresent();
            boolean bothQuotesFresh = bothQuotesPresent && callLeg.quoteFresh() && putLeg.quoteFresh();
            boolean bothOiValid = bothListed && callLeg.hasValidOi() && putLeg.hasValidOi();

            if (bothQuotesPresent) bothLiveQuotesCount++;
            if (bothQuotesFresh) bothFreshQuotesCount++;
            if (bothOiValid) bothValidOiCount++;

            if (!bothQuotesFresh || !bothOiValid) {
                incompleteStrikes.add(strike);
            }

            double strikeDouble = strike.doubleValue();
            double moneyness = strikeDouble / spotDouble;
            double distFromSpotPct = ((strikeDouble - spotDouble) / spotDouble) * 100.0;

            boolean isAtm = atmStrike != null && strike.compareTo(atmStrike) == 0;
            boolean isNearAtm = isAtm || Math.abs(moneyness - 1.0) <= nearAtmMoneynessBandRatio;

            MoneynessBucket callBucket = isAtm
                    ? MoneynessBucket.ATM
                    : (strike.compareTo(spotPrice) < 0 ? MoneynessBucket.ITM : MoneynessBucket.OTM);
            MoneynessBucket putBucket = isAtm
                    ? MoneynessBucket.ATM
                    : (strike.compareTo(spotPrice) > 0 ? MoneynessBucket.ITM : MoneynessBucket.OTM);

            Double strikeOiPcr = pcrCalculator.computeStrikeOiPcr(putLeg.openInterest(), callLeg.openInterest());
            Double strikeVolPcr = pcrCalculator.computeStrikeVolumePcr(putLeg.cumulativeVolume(), callLeg.cumulativeVolume());

            Long combinedOi = (callLeg.hasValidOi() && putLeg.hasValidOi())
                    ? (callLeg.openInterest() + putLeg.openInterest())
                    : null;
            Long combinedVol = (callLeg.hasValidVolume() && putLeg.hasValidVolume())
                    ? (callLeg.cumulativeVolume() + putLeg.cumulativeVolume())
                    : null;

            Instant obsTime = resolvePairTimestamp(callLeg, putLeg, marketAsOfTimestamp);

            pairedStrikes.add(new StrikeAnalytics(
                    strike,
                    moneyness,
                    distFromSpotPct,
                    isAtm,
                    isNearAtm,
                    callBucket,
                    putBucket,
                    bothListed,
                    bothQuotesPresent,
                    bothQuotesFresh,
                    bothOiValid,
                    callLeg,
                    putLeg,
                    strikeOiPcr,
                    strikeVolPcr,
                    combinedOi,
                    combinedVol,
                    null,
                    null,
                    null,
                    null,
                    obsTime
            ));
        }

        double liveCoverage = totalListedStrikes > 0 ? ((double) bothLiveQuotesCount / totalListedStrikes) : 0.0;
        double freshCoverage = totalListedStrikes > 0 ? ((double) bothFreshQuotesCount / totalListedStrikes) : 0.0;
        double oiCoverage = totalListedStrikes > 0 ? ((double) bothValidOiCount / totalListedStrikes) : 0.0;
        boolean meetsThreshold = freshCoverage >= minValidPairCoverageThreshold && oiCoverage >= minValidPairCoverageThreshold;

        List<String> flags = new ArrayList<>();
        if (missingContractCount > 0) {
            flags.add("UNPAIRED_LISTED_CONTRACTS:" + missingContractCount);
        }
        if (missingOrStaleQuoteCount > 0) {
            flags.add("MISSING_OR_STALE_OPTION_QUOTES:" + missingOrStaleQuoteCount);
        }
        if (missingOiContractCount > 0) {
            flags.add("MISSING_OPEN_INTEREST_CONTRACTS:" + missingOiContractCount);
        }
        if (!meetsThreshold) {
            flags.add("CHAIN_COVERAGE_BELOW_CONFIGURED_MINIMUM");
        }

        ChainCompleteness completeness = new ChainCompleteness(
                totalListedStrikes,
                totalListedContracts,
                bothListedCount,
                bothLiveQuotesCount,
                bothFreshQuotesCount,
                bothValidOiCount,
                missingContractCount,
                missingOrStaleQuoteCount,
                missingOiContractCount,
                liveCoverage,
                freshCoverage,
                oiCoverage,
                meetsThreshold,
                incompleteStrikes,
                flags
        );

        return new PairedChainResult(atmStrike, pairedStrikes, completeness);
    }

    private LegMetrics buildLegMetrics(
            OptionContractMetadata contract,
            OptionMarketState state,
            boolean quoteFresh,
            Double impliedVol,
            Double delta,
            Map<Long, ContractHistoricalStatePoint> priorMap,
            Map<Long, ContractHistoricalStatePoint> map15m,
            Map<Long, ContractHistoricalStatePoint> map30m
    ) {
        if (contract == null) {
            return new LegMetrics(
                    null, null, null, false, false, false,
                    null, null, null, null, null, null, null,
                    null, null, null, null, null,
                    StrikeAnalytics.OiBuildUpClassification.INSUFFICIENT_DATA,
                    null, null, null, null
            );
        }

        long token = contract.instrumentToken();
        if (state == null) {
            return new LegMetrics(
                    token,
                    contract.identity(),
                    contract.tradingSymbol(),
                    true,
                    false,
                    false,
                    null, null, null, null, null, null, null,
                    null, null, null, null, null,
                    StrikeAnalytics.OiBuildUpClassification.INSUFFICIENT_DATA,
                    impliedVol,
                    delta,
                    null,
                    null
            );
        }

        ContractHistoricalStatePoint priorPt = priorMap != null ? priorMap.get(token) : null;
        ContractHistoricalStatePoint pt15m = map15m != null ? map15m.get(token) : null;
        ContractHistoricalStatePoint pt30m = map30m != null ? map30m.get(token) : null;

        OiChangeMetrics oiChanges = oiChangeCalculator.computeContractOiChanges(
                state.lastPrice(),
                state.openInterest(),
                state.openInterestDelta(),
                priorPt,
                pt15m,
                pt30m
        );

        return new LegMetrics(
                token,
                contract.identity(),
                contract.tradingSymbol(),
                true,
                true,
                quoteFresh,
                state.lastPrice(),
                state.bestBidPrice(),
                state.bestAskPrice(),
                state.midPrice(),
                oiChanges.priceChangeRecent(),
                state.cumulativeVolume(),
                state.intervalVolumeDelta(),
                state.openInterest(),
                oiChanges.oiChangeRecent(),
                oiChanges.oiChange15m(),
                oiChanges.oiChange30m(),
                oiChanges.oiChangePercentRecent(),
                oiChanges.buildUpClassification(),
                impliedVol,
                delta,
                state.quoteState().quoteQualityStatus(),
                state.exchangeTimestamp()
        );
    }

    private Instant resolvePairTimestamp(LegMetrics call, LegMetrics put, Instant fallback) {
        Instant cTime = call != null ? call.exchangeTimestamp() : null;
        Instant pTime = put != null ? put.exchangeTimestamp() : null;
        if (cTime != null && pTime != null) {
            return cTime.isAfter(pTime) ? cTime : pTime;
        }
        if (cTime != null) return cTime;
        if (pTime != null) return pTime;
        return fallback != null ? fallback : Instant.now();
    }
}