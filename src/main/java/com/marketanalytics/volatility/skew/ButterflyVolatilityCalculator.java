package com.marketanalytics.volatility.skew;

import org.springframework.stereotype.Component;

/**
 * Computes true 25-Delta Butterfly (Smile Curvature):
 * BF_25 = ((IV_25DeltaCall + IV_25DeltaPut) / 2.0) - IV_ATM
 */
@Component
public class ButterflyVolatilityCalculator {

    public Double calculate25DeltaButterfly(
            Double call25DeltaIv,
            Double put25DeltaIv,
            Double atmImpliedVolatility
    ) {
        if (call25DeltaIv == null || put25DeltaIv == null || atmImpliedVolatility == null
                || Double.isNaN(call25DeltaIv) || Double.isNaN(put25DeltaIv) || Double.isNaN(atmImpliedVolatility)
                || atmImpliedVolatility <= 0.0) {
            return null;
        }
        return (0.5 * (call25DeltaIv + put25DeltaIv)) - atmImpliedVolatility;
    }
}