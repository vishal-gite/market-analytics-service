package com.marketanalytics.optionchain.model;

import com.marketanalytics.optionchain.maxpain.MaxPainResult;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

/**
 * Aggregated expiry-level option chain summary matching Section 10 and Section 22.3 output specifications.
 */
public record ExpiryAnalytics(
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal referenceForwardPrice,
        double timeToExpiryYears,
        int contractLotSize,
        BigDecimal atmStrikePrice,
        Double atmCallIv,
        Double atmPutIv,
        Double atmCompositeIv,
        Long totalCallOpenInterest,
        Long totalPutOpenInterest,
        Double pcrOiOverall,
        Double pcrOiNearAtm,
        Double pcrOiOtm,
        Double pcrOiItm,
        Double pcrVolumeOverall,
        Double pcrVolumeNearAtm,
        Double pcrVolumeOtm,
        Double pcrVolumeItm,
        Double pcrRollingIntervalVolume,
        Double pcrOiChangeRatioRecent,
        Double pcrOiChangeRatio15m,
        Double pcrOiChangeRatio30m,
        BigDecimal maxPainStrike,
        MaxPainResult maxPainResult,
        OpenInterestAnalytics openInterestAnalytics,
        ChainCompleteness chainCompleteness,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public ExpiryAnalytics {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(spotPrice, "spotPrice cannot be null");
        Objects.requireNonNull(openInterestAnalytics, "openInterestAnalytics cannot be null");
        Objects.requireNonNull(chainCompleteness, "chainCompleteness cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }
}