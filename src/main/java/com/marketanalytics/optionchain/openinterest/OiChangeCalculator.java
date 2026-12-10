package com.marketanalytics.optionchain.openinterest;

import com.marketanalytics.optionchain.model.StrikeAnalytics.OiBuildUpClassification;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * Computes Open Interest changes (Delta OI = OI_t - OI_previous) across multiple lookback horizons
 * and assigns descriptive Price + OI heuristic labels (Section 10.5).
 */
@Component
public class OiChangeCalculator {

    public record ContractHistoricalStatePoint(
            long instrumentToken,
            BigDecimal lastPrice,
            Long openInterest,
            Long cumulativeVolume
    ) {}

    public record OiChangeMetrics(
            BigDecimal priceChangeRecent,
            Long oiChangeRecent,
            Double oiChangePercentRecent,
            Long oiChange15m,
            Long oiChange30m,
            OiBuildUpClassification buildUpClassification
    ) {}

    public OiChangeMetrics computeContractOiChanges(
            BigDecimal currentPrice,
            Long currentOi,
            Long tickLevelOiDelta,
            ContractHistoricalStatePoint priorSnapshotPoint,
            ContractHistoricalStatePoint point15mAgo,
            ContractHistoricalStatePoint point30mAgo
    ) {
        if (currentOi == null || currentOi < 0L) {
            return new OiChangeMetrics(
                    null,
                    null,
                    null,
                    null,
                    null,
                    OiBuildUpClassification.INSUFFICIENT_DATA
            );
        }

        BigDecimal priceDelta = null;
        if (currentPrice != null && priorSnapshotPoint != null && priorSnapshotPoint.lastPrice() != null) {
            priceDelta = currentPrice.subtract(priorSnapshotPoint.lastPrice());
        }

        Long recentOiDelta = null;
        Double recentOiPct = null;
        if (priorSnapshotPoint != null && priorSnapshotPoint.openInterest() != null && priorSnapshotPoint.openInterest() >= 0L) {
            long priorOi = priorSnapshotPoint.openInterest();
            recentOiDelta = currentOi - priorOi;
            if (priorOi > 0L) {
                recentOiPct = ((double) recentOiDelta / (double) priorOi) * 100.0;
            }
        } else if (tickLevelOiDelta != null) {
            recentOiDelta = tickLevelOiDelta;
            long impliedPrior = currentOi - tickLevelOiDelta;
            if (impliedPrior > 0L) {
                recentOiPct = ((double) tickLevelOiDelta / (double) impliedPrior) * 100.0;
            }
        }

        Long delta15m = computeHorizonDelta(currentOi, point15mAgo);
        Long delta30m = computeHorizonDelta(currentOi, point30mAgo);

        // Use 15m delta if recent snapshot delta is 0 but 15m window has movement, otherwise recent delta
        Long effectiveClassificationOiDelta = (recentOiDelta != null && recentOiDelta != 0L)
                ? recentOiDelta
                : delta15m;
        BigDecimal effectivePriceDelta = priceDelta;
        if ((effectivePriceDelta == null || effectivePriceDelta.compareTo(BigDecimal.ZERO) == 0)
                && currentPrice != null && point15mAgo != null && point15mAgo.lastPrice() != null) {
            effectivePriceDelta = currentPrice.subtract(point15mAgo.lastPrice());
        }

        OiBuildUpClassification classification = classifyPriceAndOiHeuristic(
                effectivePriceDelta,
                effectiveClassificationOiDelta
        );

        return new OiChangeMetrics(
                priceDelta,
                recentOiDelta,
                recentOiPct,
                delta15m,
                delta30m,
                classification
        );
    }

    private Long computeHorizonDelta(Long currentOi, ContractHistoricalStatePoint historicalPoint) {
        if (currentOi == null || historicalPoint == null
                || historicalPoint.openInterest() == null || historicalPoint.openInterest() < 0L) {
            return null;
        }
        return currentOi - historicalPoint.openInterest();
    }

    /**
     * Evaluates Section 10.5 Price + OI heuristic matrix:
     * - Price Up   + OI Up   -> LONG_BUILD_UP_CANDIDATE
     * - Price Down + OI Up   -> SHORT_BUILD_UP_CANDIDATE
     * - Price Up   + OI Down -> SHORT_COVERING_CANDIDATE
     * - Price Down + OI Down -> LONG_UNWINDING_CANDIDATE
     */
    public OiBuildUpClassification classifyPriceAndOiHeuristic(BigDecimal priceChange, Long oiChange) {
        if (priceChange == null || oiChange == null) {
            return OiBuildUpClassification.INSUFFICIENT_DATA;
        }
        int priceCmp = priceChange.compareTo(BigDecimal.ZERO);
        if (priceCmp == 0 || oiChange == 0L) {
            return OiBuildUpClassification.UNCHANGED_OR_NEUTRAL;
        }
        if (priceCmp > 0 && oiChange > 0L) {
            return OiBuildUpClassification.LONG_BUILD_UP_CANDIDATE;
        }
        if (priceCmp < 0 && oiChange > 0L) {
            return OiBuildUpClassification.SHORT_BUILD_UP_CANDIDATE;
        }
        if (priceCmp > 0) {
            return OiBuildUpClassification.SHORT_COVERING_CANDIDATE;
        }
        return OiBuildUpClassification.LONG_UNWINDING_CANDIDATE;
    }
}