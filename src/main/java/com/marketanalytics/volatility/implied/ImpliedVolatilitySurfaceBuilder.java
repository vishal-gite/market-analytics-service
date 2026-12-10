package com.marketanalytics.volatility.implied;

import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import com.marketanalytics.volatility.implied.AtmImpliedVolatilityCalculator.AtmIvMetrics;
import com.marketanalytics.volatility.model.ImpliedVolatilityObservation;
import com.marketanalytics.volatility.model.VolatilitySmilePoint;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Builds an expiry's ImpliedVolatilitySurface from validated option IV/Greek observations
 * and provides validated log-moneyness and Delta-space interpolation.
 */
@Component
public class ImpliedVolatilitySurfaceBuilder {

    private final AtmImpliedVolatilityCalculator atmCalculator;

    public ImpliedVolatilitySurfaceBuilder(AtmImpliedVolatilityCalculator atmCalculator) {
        this.atmCalculator = atmCalculator;
    }

    public VolatilitySurface buildSurface(
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal spotPrice,
            BigDecimal forwardPrice,
            double timeToExpiryYears,
            NavigableSet<BigDecimal> masterListedStrikes,
            Collection<ImpliedVolatilityObservation> observations,
            Instant marketAsOfTimestamp
    ) {
        BigDecimal effectiveForward = (forwardPrice != null && forwardPrice.compareTo(BigDecimal.ZERO) > 0)
                ? forwardPrice
                : spotPrice;

        Map<BigDecimal, ImpliedVolatilityObservation> callsByStrike = new HashMap<>();
        Map<BigDecimal, ImpliedVolatilityObservation> putsByStrike = new HashMap<>();
        NavigableSet<BigDecimal> allStrikes = new TreeSet<>();

        if (masterListedStrikes != null) {
            for (BigDecimal k : masterListedStrikes) {
                allStrikes.add(k.stripTrailingZeros());
            }
        }

        if (observations != null) {
            for (ImpliedVolatilityObservation obs : observations) {
                if (obs == null || !expiryDate.equals(obs.expiryDate())) {
                    continue;
                }
                BigDecimal normStrike = obs.strikePrice().stripTrailingZeros();
                allStrikes.add(normStrike);
                if (obs.optionType() == OptionType.CE) {
                    callsByStrike.put(normStrike, obs);
                } else if (obs.optionType() == OptionType.PE) {
                    putsByStrike.put(normStrike, obs);
                }
            }
        }

        double spotDouble = spotPrice.doubleValue();
        double forwardDouble = effectiveForward.doubleValue();

        // First pass to identify nearest ATM strike
        BigDecimal nearestAtmStrike = allStrikes.stream()
                .min(Comparator.comparing(k -> k.subtract(spotPrice).abs()))
                .orElse(null);

        List<VolatilitySmilePoint> rawPoints = new ArrayList<>(allStrikes.size());
        int validIvStrikes = 0;

        for (BigDecimal strike : allStrikes) {
            ImpliedVolatilityObservation callObs = callsByStrike.get(strike);
            ImpliedVolatilityObservation putObs = putsByStrike.get(strike);

            Double callIv = (callObs != null && callObs.hasUsableIv()) ? callObs.impliedVolatility() : null;
            Double putIv = (putObs != null && putObs.hasUsableIv()) ? putObs.impliedVolatility() : null;

            Double callDelta = (callObs != null && callObs.hasUsableDelta()) ? callObs.delta() : null;
            Double putDelta = (putObs != null && putObs.hasUsableDelta()) ? putObs.delta() : null;

            double strikeDouble = strike.doubleValue();
            double simpleMoneyness = spotDouble > 0.0 ? (strikeDouble / spotDouble) : 0.0;
            double logMoneyness = (forwardDouble > 0.0 && strikeDouble > 0.0) ? Math.log(strikeDouble / forwardDouble) : 0.0;

            boolean isAtm = nearestAtmStrike != null && strike.compareTo(nearestAtmStrike) == 0;
            Double otmCompositeIv = resolveOtmCompositeIv(strikeDouble, forwardDouble, callIv, putIv);

            QuoteQualityStatus callQuality = callObs != null ? callObs.quoteQualityStatus() : QuoteQualityStatus.UNINITIALIZED;
            QuoteQualityStatus putQuality = putObs != null ? putObs.quoteQualityStatus() : QuoteQualityStatus.UNINITIALIZED;

            Instant pointTime = resolvePointTimestamp(callObs, putObs, marketAsOfTimestamp);

            VolatilitySmilePoint point = new VolatilitySmilePoint(
                    strike,
                    simpleMoneyness,
                    logMoneyness,
                    callIv,
                    putIv,
                    callObs != null ? callObs.bidImpliedVolatility() : null,
                    callObs != null ? callObs.askImpliedVolatility() : null,
                    putObs != null ? putObs.bidImpliedVolatility() : null,
                    putObs != null ? putObs.askImpliedVolatility() : null,
                    callDelta,
                    putDelta,
                    otmCompositeIv,
                    callQuality,
                    putQuality,
                    isAtm,
                    pointTime
            );
            rawPoints.add(point);

            if (point.hasAnyValidIv()) {
                validIvStrikes++;
            }
        }

        AtmIvMetrics atmMetrics = atmCalculator.computeAtmMetrics(effectiveForward, rawPoints);
        int totalStrikes = allStrikes.size();
        double coverage = totalStrikes > 0 ? ((double) validIvStrikes / (double) totalStrikes) : 0.0;

        List<String> flags = new ArrayList<>();
        if (atmMetrics.atmCompositeIv() == null) {
            flags.add("ATM_IV_UNAVAILABLE");
        }
        if (coverage < 0.50) {
            flags.add("SPARSE_IV_SURFACE_COVERAGE");
        }

        Instant effectiveAsOf = marketAsOfTimestamp != null ? marketAsOfTimestamp : Instant.now();

        return new VolatilitySurface(
                UUID.randomUUID(),
                underlyingSymbol,
                expiryDate,
                spotPrice,
                effectiveForward,
                timeToExpiryYears,
                atmMetrics.atmStrikePrice() != null ? atmMetrics.atmStrikePrice() : nearestAtmStrike,
                atmMetrics.atmCallIv(),
                atmMetrics.atmPutIv(),
                atmMetrics.atmCompositeIv(),
                atmMetrics.forwardInterpolatedAtmIv(),
                rawPoints,
                totalStrikes,
                validIvStrikes,
                coverage,
                effectiveAsOf,
                Instant.now(),
                flags
        );
    }

    /**
     * Interpolates Call Implied Volatility at a target positive Call Delta (e.g., +0.25 for 25-Delta Call).
     * Requires bracketing Call options with valid converged Deltas on both sides of targetCallDelta.
     */
    public Optional<Double> interpolateCallIvAtTargetDelta(VolatilitySurface surface, double targetCallDelta) {
        if (surface == null || targetCallDelta <= 0.0 || targetCallDelta >= 1.0) {
            return Optional.empty();
        }

        // As strike increases, Call Delta decreases monotonically from ~1.0 towards 0.0
        VolatilitySmilePoint higherDeltaPoint = null; // delta >= targetCallDelta
        VolatilitySmilePoint lowerDeltaPoint = null;  // delta <= targetCallDelta

        for (VolatilitySmilePoint pt : surface.smilePoints()) {
            if (pt.callImpliedVolatility() == null || pt.callDelta() == null) {
                continue;
            }
            double d = pt.callDelta();
            if (d >= targetCallDelta) {
                if (higherDeltaPoint == null || d < higherDeltaPoint.callDelta()) {
                    higherDeltaPoint = pt;
                }
            }
            if (d <= targetCallDelta) {
                if (lowerDeltaPoint == null || d > lowerDeltaPoint.callDelta()) {
                    lowerDeltaPoint = pt;
                }
            }
        }

        if (higherDeltaPoint == null || lowerDeltaPoint == null) {
            return Optional.empty();
        }

        double dHigh = higherDeltaPoint.callDelta();
        double dLow = lowerDeltaPoint.callDelta();
        // Guard against excessively wide delta gaps (> 0.25 delta span)
        if ((dHigh - dLow) > 0.25) {
            return Optional.empty();
        }
        if (Math.abs(dHigh - dLow) < 1e-6) {
            return Optional.of(higherDeltaPoint.callImpliedVolatility());
        }

        double weight = (targetCallDelta - dLow) / (dHigh - dLow);
        double interpolatedIv = lowerDeltaPoint.callImpliedVolatility()
                + weight * (higherDeltaPoint.callImpliedVolatility() - lowerDeltaPoint.callImpliedVolatility());
        return Optional.of(interpolatedIv);
    }

    /**
     * Interpolates Put Implied Volatility at a target negative Put Delta (e.g., -0.25 for 25-Delta Put).
     * Requires bracketing Put options with valid converged Deltas on both sides of targetPutDelta.
     */
    public Optional<Double> interpolatePutIvAtTargetDelta(VolatilitySurface surface, double targetPutDelta) {
        if (surface == null || targetPutDelta >= 0.0 || targetPutDelta <= -1.0) {
            return Optional.empty();
        }

        // As strike increases, Put Delta decreases from ~0.0 (deep OTM) towards -1.0 (deep ITM)
        VolatilitySmilePoint lessNegativePoint = null; // delta >= targetPutDelta (e.g., -0.18 >= -0.25)
        VolatilitySmilePoint moreNegativePoint = null; // delta <= targetPutDelta (e.g., -0.32 <= -0.25)

        for (VolatilitySmilePoint pt : surface.smilePoints()) {
            if (pt.putImpliedVolatility() == null || pt.putDelta() == null) {
                continue;
            }
            double d = pt.putDelta();
            if (d >= targetPutDelta) {
                if (lessNegativePoint == null || d < lessNegativePoint.putDelta()) {
                    lessNegativePoint = pt;
                }
            }
            if (d <= targetPutDelta) {
                if (moreNegativePoint == null || d > moreNegativePoint.putDelta()) {
                    moreNegativePoint = pt;
                }
            }
        }

        if (lessNegativePoint == null || moreNegativePoint == null) {
            return Optional.empty();
        }

        double dUpper = lessNegativePoint.putDelta();
        double dLower = moreNegativePoint.putDelta();
        if ((dUpper - dLower) > 0.25) {
            return Optional.empty();
        }
        if (Math.abs(dUpper - dLower) < 1e-6) {
            return Optional.of(lessNegativePoint.putImpliedVolatility());
        }

        double weight = (targetPutDelta - dLower) / (dUpper - dLower);
        double interpolatedIv = moreNegativePoint.putImpliedVolatility()
                + weight * (lessNegativePoint.putImpliedVolatility() - moreNegativePoint.putImpliedVolatility());
        return Optional.of(interpolatedIv);
    }

    private Double resolveOtmCompositeIv(double strike, double forward, Double callIv, Double putIv) {
        if (Math.abs(strike - forward) < 1e-4) {
            if (callIv != null && putIv != null) {
                return 0.5 * (callIv + putIv);
            }
            return callIv != null ? callIv : putIv;
        }
        if (strike < forward) {
            return putIv != null ? putIv : callIv;
        }
        return callIv != null ? callIv : putIv;
    }

    private Instant resolvePointTimestamp(
            ImpliedVolatilityObservation callObs,
            ImpliedVolatilityObservation putObs,
            Instant fallback
    ) {
        if (callObs != null && putObs != null) {
            return callObs.exchangeTimestamp().isAfter(putObs.exchangeTimestamp())
                    ? callObs.exchangeTimestamp()
                    : putObs.exchangeTimestamp();
        }
        if (callObs != null) {
            return callObs.exchangeTimestamp();
        }
        if (putObs != null) {
            return putObs.exchangeTimestamp();
        }
        return fallback != null ? fallback : Instant.now();
    }
}