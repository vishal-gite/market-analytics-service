package com.marketanalytics.optionchain.openinterest;

import com.marketanalytics.optionchain.model.OpenInterestAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import com.marketanalytics.optionchain.model.StrikeAnalytics.OiBuildUpClassification;
import com.marketanalytics.optionchain.openinterest.OiConcentrationCalculator.OiConcentrationMetrics;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Analyzes strike-wise OI and Volume distributions across the option chain,
 * computing ITM/OTM/ATM partitions, build-up tallies, and per-strike distribution shares.
 */
@Component
public class OiDistributionAnalyzer {

    public record OiDistributionBundle(
            List<StrikeAnalytics> enrichedStrikes,
            OpenInterestAnalytics openInterestAnalytics
    ) {}

    private final OiConcentrationCalculator concentrationCalculator;

    public OiDistributionAnalyzer(OiConcentrationCalculator concentrationCalculator) {
        this.concentrationCalculator = concentrationCalculator;
    }

    public OiDistributionBundle analyzeDistribution(
            List<StrikeAnalytics> rawStrikes,
            BigDecimal atmStrikePrice,
            BigDecimal prior15mCallCenterStrike,
            BigDecimal prior15mPutCenterStrike
    ) {
        long totalCallOi = 0L;
        long totalPutOi = 0L;
        long totalCallVol = 0L;
        long totalPutVol = 0L;
        long totalCallIntervalVol = 0L;
        long totalPutIntervalVol = 0L;

        long netCallOiDeltaRecent = 0L;
        long netPutOiDeltaRecent = 0L;
        long netCallOiDelta15m = 0L;
        long netPutOiDelta15m = 0L;
        long netCallOiDelta30m = 0L;
        long netPutOiDelta30m = 0L;

        boolean anyCallOiObserved = false;
        boolean anyPutOiObserved = false;
        boolean anyCallVolObserved = false;
        boolean anyPutVolObserved = false;
        boolean anyCallOiDelta15m = false;
        boolean anyPutOiDelta15m = false;
        boolean anyCallOiDelta30m = false;
        boolean anyPutOiDelta30m = false;

        long itmCallOi = 0L;
        long otmCallOi = 0L;
        long itmPutOi = 0L;
        long otmPutOi = 0L;

        Long atmCallOi = null;
        Long atmPutOi = null;

        int callLongBuild = 0, callShortBuild = 0, callShortCover = 0, callLongUnwind = 0;
        int putLongBuild = 0, putShortBuild = 0, putShortCover = 0, putLongUnwind = 0;

        for (StrikeAnalytics sa : rawStrikes) {
            var call = sa.callLeg();
            var put = sa.putLeg();

            if (call != null) {
                if (call.hasValidOi()) {
                    anyCallOiObserved = true;
                    long oi = call.openInterest();
                    totalCallOi += oi;
                    if (sa.callMoneynessBucket() == MoneynessBucket.ITM) {
                        itmCallOi += oi;
                    } else if (sa.callMoneynessBucket() == MoneynessBucket.OTM) {
                        otmCallOi += oi;
                    }
                    if (sa.atmStrike()) {
                        atmCallOi = oi;
                    }
                }
                if (call.hasValidVolume()) {
                    anyCallVolObserved = true;
                    totalCallVol += call.cumulativeVolume();
                }
                if (call.intervalVolumeDelta() != null && call.intervalVolumeDelta() >= 0L) {
                    totalCallIntervalVol += call.intervalVolumeDelta();
                }
                if (call.oiChangeRecent() != null) {
                    netCallOiDeltaRecent += call.oiChangeRecent();
                }
                if (call.oiChange15m() != null) {
                    anyCallOiDelta15m = true;
                    netCallOiDelta15m += call.oiChange15m();
                }
                if (call.oiChange30m() != null) {
                    anyCallOiDelta30m = true;
                    netCallOiDelta30m += call.oiChange30m();
                }

                OiBuildUpClassification cClass = call.buildUpClassification();
                if (cClass == OiBuildUpClassification.LONG_BUILD_UP_CANDIDATE) callLongBuild++;
                else if (cClass == OiBuildUpClassification.SHORT_BUILD_UP_CANDIDATE) callShortBuild++;
                else if (cClass == OiBuildUpClassification.SHORT_COVERING_CANDIDATE) callShortCover++;
                else if (cClass == OiBuildUpClassification.LONG_UNWINDING_CANDIDATE) callLongUnwind++;
            }

            if (put != null) {
                if (put.hasValidOi()) {
                    anyPutOiObserved = true;
                    long oi = put.openInterest();
                    totalPutOi += oi;
                    if (sa.putMoneynessBucket() == MoneynessBucket.ITM) {
                        itmPutOi += oi;
                    } else if (sa.putMoneynessBucket() == MoneynessBucket.OTM) {
                        otmPutOi += oi;
                    }
                    if (sa.atmStrike()) {
                        atmPutOi = oi;
                    }
                }
                if (put.hasValidVolume()) {
                    anyPutVolObserved = true;
                    totalPutVol += put.cumulativeVolume();
                }
                if (put.intervalVolumeDelta() != null && put.intervalVolumeDelta() >= 0L) {
                    totalPutIntervalVol += put.intervalVolumeDelta();
                }
                if (put.oiChangeRecent() != null) {
                    netPutOiDeltaRecent += put.oiChangeRecent();
                }
                if (put.oiChange15m() != null) {
                    anyPutOiDelta15m = true;
                    netPutOiDelta15m += put.oiChange15m();
                }
                if (put.oiChange30m() != null) {
                    anyPutOiDelta30m = true;
                    netPutOiDelta30m += put.oiChange30m();
                }

                OiBuildUpClassification pClass = put.buildUpClassification();
                if (pClass == OiBuildUpClassification.LONG_BUILD_UP_CANDIDATE) putLongBuild++;
                else if (pClass == OiBuildUpClassification.SHORT_BUILD_UP_CANDIDATE) putShortBuild++;
                else if (pClass == OiBuildUpClassification.SHORT_COVERING_CANDIDATE) putShortCover++;
                else if (pClass == OiBuildUpClassification.LONG_UNWINDING_CANDIDATE) putLongUnwind++;
            }
        }

        long totalCombinedOi = totalCallOi + totalPutOi;
        long totalCombinedVol = totalCallVol + totalPutVol;

        // Enrich each StrikeAnalytics with its exact share of total expiry OI and Volume
        List<StrikeAnalytics> enrichedStrikes = new ArrayList<>(rawStrikes.size());
        for (StrikeAnalytics sa : rawStrikes) {
            Double callOiShare = (totalCallOi > 0L && sa.callLeg() != null && sa.callLeg().hasValidOi())
                    ? ((double) sa.callLeg().openInterest() / (double) totalCallOi)
                    : null;
            Double putOiShare = (totalPutOi > 0L && sa.putLeg() != null && sa.putLeg().hasValidOi())
                    ? ((double) sa.putLeg().openInterest() / (double) totalPutOi)
                    : null;
            Double combinedOiShare = (totalCombinedOi > 0L && sa.combinedOpenInterest() != null)
                    ? ((double) sa.combinedOpenInterest() / (double) totalCombinedOi)
                    : null;
            Double combinedVolShare = (totalCombinedVol > 0L && sa.combinedCumulativeVolume() != null)
                    ? ((double) sa.combinedCumulativeVolume() / (double) totalCombinedVol)
                    : null;

            enrichedStrikes.add(sa.withDistributionShares(
                    callOiShare,
                    putOiShare,
                    combinedOiShare,
                    combinedVolShare
            ));
        }

        OiConcentrationMetrics conc = concentrationCalculator.computeConcentration(
                enrichedStrikes,
                totalCallOi,
                totalPutOi,
                prior15mCallCenterStrike,
                prior15mPutCenterStrike
        );

        Long atmCombinedOi = (atmCallOi != null && atmPutOi != null)
                ? (atmCallOi + atmPutOi)
                : (atmCallOi != null ? atmCallOi : atmPutOi);

        OpenInterestAnalytics oiAnalytics = new OpenInterestAnalytics(
                anyCallOiObserved ? totalCallOi : null,
                anyPutOiObserved ? totalPutOi : null,
                (anyCallOiObserved || anyPutOiObserved) ? totalCombinedOi : null,
                anyCallVolObserved ? totalCallVol : null,
                anyPutVolObserved ? totalPutVol : null,
                anyCallVolObserved ? totalCallIntervalVol : null,
                anyPutVolObserved ? totalPutIntervalVol : null,
                anyCallOiObserved ? netCallOiDeltaRecent : null,
                anyPutOiObserved ? netPutOiDeltaRecent : null,
                anyCallOiDelta15m ? netCallOiDelta15m : null,
                anyPutOiDelta15m ? netPutOiDelta15m : null,
                anyCallOiDelta30m ? netCallOiDelta30m : null,
                anyPutOiDelta30m ? netPutOiDelta30m : null,
                conc.highestCallOiStrike(),
                conc.highestCallOiValue(),
                conc.secondHighestCallOiStrike(),
                conc.secondHighestCallOiValue(),
                conc.highestPutOiStrike(),
                conc.highestPutOiValue(),
                conc.secondHighestPutOiStrike(),
                conc.secondHighestPutOiValue(),
                atmStrikePrice,
                atmCallOi,
                atmPutOi,
                atmCombinedOi,
                conc.top5CallOiConcentrationRatio(),
                conc.top5PutOiConcentrationRatio(),
                conc.top5CombinedOiConcentrationRatio(),
                conc.callOiHerfindahlIndex(),
                conc.putOiHerfindahlIndex(),
                conc.callOiWeightedCenterStrike(),
                conc.putOiWeightedCenterStrike(),
                conc.callOiCenterShiftFrom15m(),
                conc.putOiCenterShiftFrom15m(),
                anyCallOiObserved ? itmCallOi : null,
                anyCallOiObserved ? otmCallOi : null,
                anyPutOiObserved ? itmPutOi : null,
                anyPutOiObserved ? otmPutOi : null,
                callLongBuild,
                callShortBuild,
                callShortCover,
                callLongUnwind,
                putLongBuild,
                putShortBuild,
                putShortCover,
                putLongUnwind,
                conc.top5CallStrikes(),
                conc.top5PutStrikes()
        );

        return new OiDistributionBundle(List.copyOf(enrichedStrikes), oiAnalytics);
    }
}