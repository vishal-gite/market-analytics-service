package com.marketanalytics.volatility.skew;

import com.marketanalytics.volatility.model.VolatilitySkewResult;
import com.marketanalytics.volatility.model.VolatilitySmilePoint;
import com.marketanalytics.volatility.model.VolatilitySurface;
import com.marketanalytics.volatility.skew.RiskReversalCalculator.Delta25RiskReversalMetrics;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Computes full VolatilitySkewResult for an option expiry:
 * - PutSkew = IV_OTMPut - IV_ATM
 * - CallSkew = IV_OTMCall - IV_ATM
 * - 25-Delta Risk Reversal (RR_25)
 * - 25-Delta Butterfly (BF_25)
 * - Log-moneyness skew slope
 */
@Component
public class VolatilitySkewCalculator {

    private final RiskReversalCalculator riskReversalCalculator;
    private final ButterflyVolatilityCalculator butterflyCalculator;
    private final double targetOtmMoneynessOffset;

    public VolatilitySkewCalculator(
            RiskReversalCalculator riskReversalCalculator,
            ButterflyVolatilityCalculator butterflyCalculator,
            @Value("${analytics.volatility.otm-skew-moneyness-offset:0.02}") double targetOtmMoneynessOffset
    ) {
        this.riskReversalCalculator = riskReversalCalculator;
        this.butterflyCalculator = butterflyCalculator;
        this.targetOtmMoneynessOffset = targetOtmMoneynessOffset > 0.0 ? targetOtmMoneynessOffset : 0.02;
    }

    public VolatilitySkewResult calculateSkew(VolatilitySurface surface) {
        List<String> flags = new ArrayList<>();
        Double atmIv = surface.forwardInterpolatedAtmIv() != null
                ? surface.forwardInterpolatedAtmIv()
                : surface.atmCompositeIv();

        if (atmIv == null || atmIv <= 0.0) {
            flags.add("MISSING_ATM_IV_FOR_SKEW");
        }

        double targetPutMoneyness = 1.0 - targetOtmMoneynessOffset;  // e.g., 98% moneyness OTM Put
        double targetCallMoneyness = 1.0 + targetOtmMoneynessOffset; // e.g., 102% moneyness OTM Call

        // 1. Resolve OTM Put strike nearest to targetPutMoneyness (strictly below spot)
        Optional<VolatilitySmilePoint> otmPutOpt = surface.smilePoints().stream()
                .filter(p -> p.strikePrice().compareTo(surface.spotPrice()) < 0 && p.putImpliedVolatility() != null)
                .min(Comparator.comparingDouble(p -> Math.abs(p.simpleMoneyness() - targetPutMoneyness)));

        BigDecimal refPutStrike = otmPutOpt.map(VolatilitySmilePoint::strikePrice).orElse(null);
        Double otmPutIv = otmPutOpt.map(VolatilitySmilePoint::putImpliedVolatility).orElse(null);
        Double putSkew = (otmPutIv != null && atmIv != null) ? (otmPutIv - atmIv) : null;

        // 2. Resolve OTM Call strike nearest to targetCallMoneyness (strictly above spot)
        Optional<VolatilitySmilePoint> otmCallOpt = surface.smilePoints().stream()
                .filter(p -> p.strikePrice().compareTo(surface.spotPrice()) > 0 && p.callImpliedVolatility() != null)
                .min(Comparator.comparingDouble(p -> Math.abs(p.simpleMoneyness() - targetCallMoneyness)));

        BigDecimal refCallStrike = otmCallOpt.map(VolatilitySmilePoint::strikePrice).orElse(null);
        Double otmCallIv = otmCallOpt.map(VolatilitySmilePoint::callImpliedVolatility).orElse(null);
        Double callSkew = (otmCallIv != null && atmIv != null) ? (otmCallIv - atmIv) : null;

        // 3. True 25-Delta Risk Reversal and 25-Delta Butterfly (never faked with strike distance)
        Delta25RiskReversalMetrics rrMetrics = riskReversalCalculator.calculate25DeltaRiskReversal(surface);
        Double bf25 = null;
        if (rrMetrics.valid25DeltaSurface()) {
            bf25 = butterflyCalculator.calculate25DeltaButterfly(
                    rrMetrics.call25DeltaIv(),
                    rrMetrics.put25DeltaIv(),
                    atmIv
            );
        } else {
            flags.add("DELTA_25_BRACKET_UNAVAILABLE_ON_SURFACE");
        }

        // 4. Compute Log-Moneyness Skew Slope around ATM
        Double logMoneynessSlope = null;
        if (otmPutOpt.isPresent() && otmCallOpt.isPresent() && otmPutIv != null && otmCallIv != null) {
            double kDiff = otmCallOpt.get().logMoneyness() - otmPutOpt.get().logMoneyness();
            if (Math.abs(kDiff) > 1e-5) {
                logMoneynessSlope = (otmCallIv - otmPutIv) / kDiff;
            }
        }

        return new VolatilitySkewResult(
                surface.underlyingSymbol(),
                surface.expiryDate(),
                surface.spotPrice(),
                surface.atmStrikePrice(),
                atmIv,
                refPutStrike,
                otmPutIv,
                putSkew,
                refCallStrike,
                otmCallIv,
                callSkew,
                rrMetrics.call25DeltaIv(),
                rrMetrics.put25DeltaIv(),
                rrMetrics.riskReversal25Delta(),
                bf25,
                logMoneynessSlope,
                rrMetrics.valid25DeltaSurface(),
                surface.marketAsOfTimestamp(),
                Instant.now(),
                flags
        );
    }
}