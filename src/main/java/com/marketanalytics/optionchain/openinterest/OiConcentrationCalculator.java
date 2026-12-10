package com.marketanalytics.optionchain.openinterest;

import com.marketanalytics.optionchain.model.OpenInterestAnalytics.StrikeOiRankingEntry;
import com.marketanalytics.optionchain.model.StrikeAnalytics;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Computes Open Interest concentration metrics (Section 10.7):
 * - Highest and Second-Highest CE/PE OI strikes
 * - Top-5 Strike OI concentration share
 * - Herfindahl-Hirschman Index (HHI) of OI concentration
 * - OI-weighted center-of-gravity strike and its temporal shift
 */
@Component
public class OiConcentrationCalculator {

    public record OiConcentrationMetrics(
            BigDecimal highestCallOiStrike,
            Long highestCallOiValue,
            BigDecimal secondHighestCallOiStrike,
            Long secondHighestCallOiValue,
            BigDecimal highestPutOiStrike,
            Long highestPutOiValue,
            BigDecimal secondHighestPutOiStrike,
            Long secondHighestPutOiValue,
            Double top5CallOiConcentrationRatio,
            Double top5PutOiConcentrationRatio,
            Double top5CombinedOiConcentrationRatio,
            Double callOiHerfindahlIndex,
            Double putOiHerfindahlIndex,
            BigDecimal callOiWeightedCenterStrike,
            BigDecimal putOiWeightedCenterStrike,
            BigDecimal callOiCenterShiftFrom15m,
            BigDecimal putOiCenterShiftFrom15m,
            List<StrikeOiRankingEntry> top5CallStrikes,
            List<StrikeOiRankingEntry> top5PutStrikes
    ) {}

    private record StrikeOiPair(BigDecimal strike, long oi) {}

    public OiConcentrationMetrics computeConcentration(
            List<StrikeAnalytics> strikes,
            long totalCallOi,
            long totalPutOi,
            BigDecimal prior15mCallCenterStrike,
            BigDecimal prior15mPutCenterStrike
    ) {
        if (strikes == null || strikes.isEmpty()) {
            return new OiConcentrationMetrics(
                    null, null, null, null, null, null, null, null,
                    null, null, null, null, null, null, null, null, null,
                    List.of(), List.of()
            );
        }

        List<StrikeOiPair> callPairs = new ArrayList<>();
        List<StrikeOiPair> putPairs = new ArrayList<>();
        List<StrikeOiPair> combinedPairs = new ArrayList<>();

        BigDecimal weightedCallSum = BigDecimal.ZERO;
        BigDecimal weightedPutSum = BigDecimal.ZERO;

        for (StrikeAnalytics sa : strikes) {
            long cOi = (sa.callLeg() != null && sa.callLeg().hasValidOi()) ? sa.callLeg().openInterest() : 0L;
            long pOi = (sa.putLeg() != null && sa.putLeg().hasValidOi()) ? sa.putLeg().openInterest() : 0L;

            if (sa.callLeg() != null && sa.callLeg().hasValidOi() && cOi > 0L) {
                callPairs.add(new StrikeOiPair(sa.strikePrice(), cOi));
                weightedCallSum = weightedCallSum.add(sa.strikePrice().multiply(BigDecimal.valueOf(cOi)));
            }
            if (sa.putLeg() != null && sa.putLeg().hasValidOi() && pOi > 0L) {
                putPairs.add(new StrikeOiPair(sa.strikePrice(), pOi));
                weightedPutSum = weightedPutSum.add(sa.strikePrice().multiply(BigDecimal.valueOf(pOi)));
            }
            if (cOi + pOi > 0L) {
                combinedPairs.add(new StrikeOiPair(sa.strikePrice(), cOi + pOi));
            }
        }

        // Sort descending by OI, tie-breaking by strike ascending
        Comparator<StrikeOiPair> byOiDesc = Comparator.comparingLong(StrikeOiPair::oi).reversed()
                .thenComparing(StrikeOiPair::strike);

        callPairs.sort(byOiDesc);
        putPairs.sort(byOiDesc);
        combinedPairs.sort(byOiDesc);

        BigDecimal highCallStrike = !callPairs.isEmpty() ? callPairs.get(0).strike() : null;
        Long highCallVal = !callPairs.isEmpty() ? callPairs.get(0).oi() : null;
        BigDecimal secCallStrike = callPairs.size() >= 2 ? callPairs.get(1).strike() : null;
        Long secCallVal = callPairs.size() >= 2 ? callPairs.get(1).oi() : null;

        BigDecimal highPutStrike = !putPairs.isEmpty() ? putPairs.get(0).strike() : null;
        Long highPutVal = !putPairs.isEmpty() ? putPairs.get(0).oi() : null;
        BigDecimal secPutStrike = putPairs.size() >= 2 ? putPairs.get(1).strike() : null;
        Long secPutVal = putPairs.size() >= 2 ? putPairs.get(1).oi() : null;

        List<StrikeOiRankingEntry> top5Calls = buildTopRankings(callPairs, totalCallOi, 5);
        List<StrikeOiRankingEntry> top5Puts = buildTopRankings(putPairs, totalPutOi, 5);

        Double top5CallShare = computeTopNShare(callPairs, totalCallOi, 5);
        Double top5PutShare = computeTopNShare(putPairs, totalPutOi, 5);
        Double top5CombinedShare = computeTopNShare(combinedPairs, totalCallOi + totalPutOi, 5);

        Double callHhi = computeHerfindahlIndex(callPairs, totalCallOi);
        Double putHhi = computeHerfindahlIndex(putPairs, totalPutOi);

        BigDecimal callCenter = totalCallOi > 0L
                ? weightedCallSum.divide(BigDecimal.valueOf(totalCallOi), 4, RoundingMode.HALF_UP)
                : null;
        BigDecimal putCenter = totalPutOi > 0L
                ? weightedPutSum.divide(BigDecimal.valueOf(totalPutOi), 4, RoundingMode.HALF_UP)
                : null;

        BigDecimal callShift = (callCenter != null && prior15mCallCenterStrike != null)
                ? callCenter.subtract(prior15mCallCenterStrike)
                : null;
        BigDecimal putShift = (putCenter != null && prior15mPutCenterStrike != null)
                ? putCenter.subtract(prior15mPutCenterStrike)
                : null;

        return new OiConcentrationMetrics(
                highCallStrike,
                highCallVal,
                secCallStrike,
                secCallVal,
                highPutStrike,
                highPutVal,
                secPutStrike,
                secPutVal,
                top5CallShare,
                top5PutShare,
                top5CombinedShare,
                callHhi,
                putHhi,
                callCenter,
                putCenter,
                callShift,
                putShift,
                top5Calls,
                top5Puts
        );
    }

    private List<StrikeOiRankingEntry> buildTopRankings(List<StrikeOiPair> sortedPairs, long totalSideOi, int limit) {
        if (sortedPairs.isEmpty() || totalSideOi <= 0L) {
            return List.of();
        }
        int count = Math.min(limit, sortedPairs.size());
        List<StrikeOiRankingEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            StrikeOiPair p = sortedPairs.get(i);
            double share = (double) p.oi() / (double) totalSideOi;
            entries.add(new StrikeOiRankingEntry(i + 1, p.strike(), p.oi(), share));
        }
        return List.copyOf(entries);
    }

    private Double computeTopNShare(List<StrikeOiPair> sortedPairs, long totalOi, int topN) {
        if (sortedPairs.isEmpty() || totalOi <= 0L) {
            return null;
        }
        long topSum = 0L;
        int limit = Math.min(topN, sortedPairs.size());
        for (int i = 0; i < limit; i++) {
            topSum += sortedPairs.get(i).oi();
        }
        return (double) topSum / (double) totalOi;
    }

    private Double computeHerfindahlIndex(List<StrikeOiPair> pairs, long totalOi) {
        if (pairs.isEmpty() || totalOi <= 0L) {
            return null;
        }
        double sumSquaredShares = 0.0;
        for (StrikeOiPair p : pairs) {
            double share = (double) p.oi() / (double) totalOi;
            sumSquaredShares += (share * share);
        }
        return sumSquaredShares;
    }
}