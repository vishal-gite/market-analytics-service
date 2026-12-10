package com.marketanalytics.optionchain.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Comprehensive expiry-level Open Interest and Volume distribution, concentration, and change analytics.
 */
public record OpenInterestAnalytics(
        Long totalCallOpenInterest,
        Long totalPutOpenInterest,
        Long totalCombinedOpenInterest,
        Long totalCallCumulativeVolume,
        Long totalPutCumulativeVolume,
        Long totalCallIntervalVolume,
        Long totalPutIntervalVolume,
        Long netCallOiChangeRecent,
        Long netPutOiChangeRecent,
        Long netCallOiChange15m,
        Long netPutOiChange15m,
        Long netCallOiChange30m,
        Long netPutOiChange30m,
        BigDecimal highestCallOiStrike,
        Long highestCallOiValue,
        BigDecimal secondHighestCallOiStrike,
        Long secondHighestCallOiValue,
        BigDecimal highestPutOiStrike,
        Long highestPutOiValue,
        BigDecimal secondHighestPutOiStrike,
        Long secondHighestPutOiValue,
        BigDecimal atmStrikePrice,
        Long atmCallOpenInterest,
        Long atmPutOpenInterest,
        Long atmCombinedOpenInterest,
        Double top5CallOiConcentrationRatio,
        Double top5PutOiConcentrationRatio,
        Double top5CombinedOiConcentrationRatio,
        Double callOiHerfindahlIndex,
        Double putOiHerfindahlIndex,
        BigDecimal callOiWeightedCenterStrike,
        BigDecimal putOiWeightedCenterStrike,
        BigDecimal callOiCenterShiftFrom15m,
        BigDecimal putOiCenterShiftFrom15m,
        Long itmCallOpenInterest,
        Long otmCallOpenInterest,
        Long itmPutOpenInterest,
        Long otmPutOpenInterest,
        int callLongBuildUpStrikesCount,
        int callShortBuildUpStrikesCount,
        int callShortCoveringStrikesCount,
        int callLongUnwindingStrikesCount,
        int putLongBuildUpStrikesCount,
        int putShortBuildUpStrikesCount,
        int putShortCoveringStrikesCount,
        int putLongUnwindingStrikesCount,
        List<StrikeOiRankingEntry> top5CallOiStrikes,
        List<StrikeOiRankingEntry> top5PutOiStrikes
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public record StrikeOiRankingEntry(
            int rank,
            BigDecimal strikePrice,
            long openInterest,
            double shareOfSideOi
    ) implements Serializable {
        public StrikeOiRankingEntry {
            Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        }
    }

    public OpenInterestAnalytics {
        top5CallOiStrikes = top5CallOiStrikes != null ? List.copyOf(top5CallOiStrikes) : List.of();
        top5PutOiStrikes = top5PutOiStrikes != null ? List.copyOf(top5PutOiStrikes) : List.of();
    }
}