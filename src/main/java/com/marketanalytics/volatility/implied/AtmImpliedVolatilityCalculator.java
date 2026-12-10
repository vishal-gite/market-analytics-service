package com.marketanalytics.volatility.implied;

import com.marketanalytics.volatility.model.VolatilitySmilePoint;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Computes At-The-Money (ATM) Implied Volatility for an option expiry using both:
 * 1. Nearest listed ATM strike CE/PE composite IV.
 * 2. Linear strike-bracketed interpolation around the underlying Spot/Forward reference price.
 */
@Component
public class AtmImpliedVolatilityCalculator {

    public record AtmIvMetrics(
            BigDecimal atmStrikePrice,
            Double atmCallIv,
            Double atmPutIv,
            Double atmCompositeIv,
            Double forwardInterpolatedAtmIv
    ) {}

    public AtmIvMetrics computeAtmMetrics(
            BigDecimal referencePrice,
            List<VolatilitySmilePoint> smilePoints
    ) {
        if (referencePrice == null || referencePrice.compareTo(BigDecimal.ZERO) <= 0
                || smilePoints == null || smilePoints.isEmpty()) {
            return new AtmIvMetrics(null, null, null, null, null);
        }

        // 1. Find nearest listed strike that has at least one valid IV (or nearest listed strike overall)
        Optional<VolatilitySmilePoint> nearestValidOpt = smilePoints.stream()
                .filter(VolatilitySmilePoint::hasAnyValidIv)
                .min(Comparator.comparing(p -> p.strikePrice().subtract(referencePrice).abs()));

        VolatilitySmilePoint atmPoint = nearestValidOpt.orElseGet(() ->
                smilePoints.stream()
                        .min(Comparator.comparing(p -> p.strikePrice().subtract(referencePrice).abs()))
                        .orElse(null)
        );

        if (atmPoint == null) {
            return new AtmIvMetrics(null, null, null, null, null);
        }

        Double callIv = atmPoint.callImpliedVolatility();
        Double putIv = atmPoint.putImpliedVolatility();
        Double compositeIv = averageIfBothPresent(callIv, putIv);

        // 2. Compute bracket-interpolated ATM IV at exact referencePrice
        Double interpolatedIv = interpolateIvAtPrice(referencePrice.doubleValue(), smilePoints, compositeIv);

        return new AtmIvMetrics(
                atmPoint.strikePrice(),
                callIv,
                putIv,
                compositeIv,
                interpolatedIv
        );
    }

    private Double interpolateIvAtPrice(
            double targetPrice,
            List<VolatilitySmilePoint> smilePoints,
            Double fallbackCompositeIv
    ) {
        VolatilitySmilePoint lower = null;
        VolatilitySmilePoint upper = null;

        for (VolatilitySmilePoint pt : smilePoints) {
            Double ptIv = resolvePointMidIv(pt);
            if (ptIv == null) {
                continue;
            }
            double strike = pt.strikePrice().doubleValue();
            if (strike <= targetPrice) {
                if (lower == null || strike > lower.strikePrice().doubleValue()) {
                    lower = pt;
                }
            }
            if (strike >= targetPrice) {
                if (upper == null || strike < upper.strikePrice().doubleValue()) {
                    upper = pt;
                }
            }
        }

        if (lower != null && upper != null) {
            double kLow = lower.strikePrice().doubleValue();
            double kHigh = upper.strikePrice().doubleValue();
            Double ivLow = resolvePointMidIv(lower);
            Double ivHigh = resolvePointMidIv(upper);
            if (ivLow != null && ivHigh != null) {
                if (Math.abs(kHigh - kLow) < 1e-6) {
                    return ivLow;
                }
                double weight = (targetPrice - kLow) / (kHigh - kLow);
                return ivLow + weight * (ivHigh - ivLow);
            }
        }
        return fallbackCompositeIv;
    }

    private Double resolvePointMidIv(VolatilitySmilePoint pt) {
        Double avg = averageIfBothPresent(pt.callImpliedVolatility(), pt.putImpliedVolatility());
        return avg != null ? avg : pt.otmCompositeImpliedVolatility();
    }

    private Double averageIfBothPresent(Double a, Double b) {
        boolean aValid = a != null && !Double.isNaN(a) && !Double.isInfinite(a) && a > 0.0;
        boolean bValid = b != null && !Double.isNaN(b) && !Double.isInfinite(b) && b > 0.0;
        if (aValid && bValid) {
            return 0.5 * (a + b);
        }
        if (aValid) {
            return a;
        }
        if (bValid) {
            return b;
        }
        return null;
    }
}