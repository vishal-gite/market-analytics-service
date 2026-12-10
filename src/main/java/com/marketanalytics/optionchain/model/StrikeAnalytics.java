package com.marketanalytics.optionchain.model;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * Strike-level analytics pairing the Call (CE) and Put (PE) contracts at a specific listed strike price.
 * Never fabricates missing contracts; missing OI or Volume values remain strictly null.
 */
public record StrikeAnalytics(
        BigDecimal strikePrice,
        double simpleMoneyness,
        double distanceFromSpotPercent,
        boolean atmStrike,
        boolean nearAtmStrike,
        MoneynessBucket callMoneynessBucket,
        MoneynessBucket putMoneynessBucket,
        boolean bothContractsListed,
        boolean pairQuotesComplete,
        boolean pairQuotesFresh,
        boolean pairOiComplete,
        LegMetrics callLeg,
        LegMetrics putLeg,
        Double strikeOiPcr,
        Double strikeVolumePcr,
        Long combinedOpenInterest,
        Long combinedCumulativeVolume,
        Double callShareOfExpiryOi,
        Double putShareOfExpiryOi,
        Double combinedShareOfExpiryOi,
        Double combinedShareOfExpiryVolume,
        Instant observationTimestamp
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum MoneynessBucket {
        ITM,
        ATM,
        OTM
    }

    /**
     * Descriptive price + OI heuristic labels (Section 10.5).
     * Strictly descriptive candidates, never treated as definitive trader identity or directional signal.
     */
    public enum OiBuildUpClassification {
        LONG_BUILD_UP_CANDIDATE,
        SHORT_BUILD_UP_CANDIDATE,
        SHORT_COVERING_CANDIDATE,
        LONG_UNWINDING_CANDIDATE,
        UNCHANGED_OR_NEUTRAL,
        INSUFFICIENT_DATA
    }

    public record LegMetrics(
            Long instrumentToken,
            InstrumentIdentity instrumentIdentity,
            String tradingSymbol,
            boolean contractListed,
            boolean liveQuotePresent,
            boolean quoteFresh,
            BigDecimal lastPrice,
            BigDecimal bestBidPrice,
            BigDecimal bestAskPrice,
            BigDecimal midPrice,
            BigDecimal priceChangeFromPriorSnapshot,
            Long cumulativeVolume,
            Long intervalVolumeDelta,
            Long openInterest,
            Long oiChangeRecent,
            Long oiChange15m,
            Long oiChange30m,
            Double oiChangePercentRecent,
            OiBuildUpClassification buildUpClassification,
            Double impliedVolatility,
            Double delta,
            QuoteQualityStatus quoteQualityStatus,
            Instant exchangeTimestamp
    ) implements Serializable {

        public boolean hasValidOi() {
            return openInterest != null && openInterest >= 0L;
        }

        public boolean hasValidVolume() {
            return cumulativeVolume != null && cumulativeVolume >= 0L;
        }
    }

    public StrikeAnalytics {
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(callMoneynessBucket, "callMoneynessBucket cannot be null");
        Objects.requireNonNull(putMoneynessBucket, "putMoneynessBucket cannot be null");
        Objects.requireNonNull(observationTimestamp, "observationTimestamp cannot be null");
        strikePrice = strikePrice.stripTrailingZeros();
    }

    public StrikeAnalytics withDistributionShares(
            Double callOiShare,
            Double putOiShare,
            Double combinedOiShare,
            Double combinedVolShare
    ) {
        return new StrikeAnalytics(
                this.strikePrice,
                this.simpleMoneyness,
                this.distanceFromSpotPercent,
                this.atmStrike,
                this.nearAtmStrike,
                this.callMoneynessBucket,
                this.putMoneynessBucket,
                this.bothContractsListed,
                this.pairQuotesComplete,
                this.pairQuotesFresh,
                this.pairOiComplete,
                this.callLeg,
                this.putLeg,
                this.strikeOiPcr,
                this.strikeVolumePcr,
                this.combinedOpenInterest,
                this.combinedCumulativeVolume,
                callOiShare,
                putOiShare,
                combinedOiShare,
                combinedVolShare,
                this.observationTimestamp
        );
    }
}