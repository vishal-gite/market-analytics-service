package com.marketanalytics.volatility.skew;

import com.marketanalytics.volatility.implied.ImpliedVolatilitySurfaceBuilder;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Computes true 25-Delta Risk Reversal:
 * RR_25 = IV(25-Delta Call) - IV(25-Delta Put)
 * Strictly requires a valid Delta-bracketed IV surface; never substitutes strike-distance approximations.
 */
@Component
public class RiskReversalCalculator {

    private static final double TARGET_CALL_25_DELTA = 0.25;
    private static final double TARGET_PUT_25_DELTA = -0.25;

    public record Delta25RiskReversalMetrics(
            Double call25DeltaIv,
            Double put25DeltaIv,
            Double riskReversal25Delta,
            boolean valid25DeltaSurface
    ) {}

    private final ImpliedVolatilitySurfaceBuilder surfaceBuilder;

    public RiskReversalCalculator(ImpliedVolatilitySurfaceBuilder surfaceBuilder) {
        this.surfaceBuilder = surfaceBuilder;
    }

    public Delta25RiskReversalMetrics calculate25DeltaRiskReversal(VolatilitySurface surface) {
        if (surface == null) {
            return new Delta25RiskReversalMetrics(null, null, null, false);
        }

        Optional<Double> call25Opt = surfaceBuilder.interpolateCallIvAtTargetDelta(surface, TARGET_CALL_25_DELTA);
        Optional<Double> put25Opt = surfaceBuilder.interpolatePutIvAtTargetDelta(surface, TARGET_PUT_25_DELTA);

        if (call25Opt.isEmpty() || put25Opt.isEmpty()) {
            return new Delta25RiskReversalMetrics(
                    call25Opt.orElse(null),
                    put25Opt.orElse(null),
                    null,
                    false
            );
        }

        double call25Iv = call25Opt.get();
        double put25Iv = put25Opt.get();
        double rr25 = call25Iv - put25Iv;

        return new Delta25RiskReversalMetrics(call25Iv, put25Iv, rr25, true);
    }
}