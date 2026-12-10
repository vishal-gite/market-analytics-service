package com.marketanalytics.optionchain.maxpain;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

/**
 * Immutable result of the Max Pain settlement payoff calculation for a single option expiry.
 * Note (Section 10.6): Max Pain is a descriptive aggregate OI payoff statistic,
 * NOT a predictive force pulling spot towards that strike.
 */
public record MaxPainResult(
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal spotPrice,
        BigDecimal maxPainStrike,
        BigDecimal minimumTotalPayoff,
        BigDecimal callPayoffAtMaxPain,
        BigDecimal putPayoffAtMaxPain,
        BigDecimal spotMinusMaxPainSpread,
        Double spotDistanceFromMaxPainPercent,
        List<BigDecimal> tiedMaxPainStrikes,
        boolean tieDetected,
        int totalListedStrikesCount,
        int evaluatedValidOiStrikesCount,
        int excludedStrikesDueToMissingOiCount,
        int contractLotSize,
        String oiUnitSemantics,
        List<StrikeSettlementPayoff> payoffCurve,
        boolean valid,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public record StrikeSettlementPayoff(
            BigDecimal candidateSettlementStrike,
            BigDecimal aggregateCallPayoff,
            BigDecimal aggregatePutPayoff,
            BigDecimal aggregateTotalPayoff
    ) implements Serializable {
        public StrikeSettlementPayoff {
            Objects.requireNonNull(candidateSettlementStrike, "candidateSettlementStrike cannot be null");
            Objects.requireNonNull(aggregateCallPayoff, "aggregateCallPayoff cannot be null");
            Objects.requireNonNull(aggregatePutPayoff, "aggregatePutPayoff cannot be null");
            Objects.requireNonNull(aggregateTotalPayoff, "aggregateTotalPayoff cannot be null");
        }
    }

    public MaxPainResult {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(oiUnitSemantics, "oiUnitSemantics cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        tiedMaxPainStrikes = tiedMaxPainStrikes != null ? List.copyOf(tiedMaxPainStrikes) : List.of();
        payoffCurve = payoffCurve != null ? List.copyOf(payoffCurve) : List.of();
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }

    public static MaxPainResult invalid(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal spotPrice,
            int totalListedStrikes,
            int excludedCount,
            int lotSize,
            Instant marketAsOfTimestamp,
            List<String> flags
    ) {
        Instant now = Instant.now();
        return new MaxPainResult(
                underlyingSymbol,
                expiryDate,
                spotPrice,
                null,
                null,
                null,
                null,
                null,
                null,
                List.of(),
                false,
                totalListedStrikes,
                0,
                excludedCount,
                lotSize,
                "CONTRACT_QUANTITY_UNITS",
                List.of(),
                false,
                marketAsOfTimestamp != null ? marketAsOfTimestamp : now,
                now,
                flags
        );
    }
}