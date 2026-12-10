package com.qfae.publishing.persistence;

import com.qfae.instrument.model.InstrumentIdentity;
import com.qfae.greeks.model.GreeksCalculationResult;
import com.qfae.liquidity.model.LiquiditySnapshot;
import com.qfae.optionchain.model.OptionChainSnapshot;
import com.qfae.pricing.model.PricingInput;
import com.qfae.pricing.model.PricingResult;
import com.qfae.quality.model.MetricQualityResult;
import com.qfae.synchronization.model.SynchronizedMarketSnapshot;
import com.qfae.volatility.model.RealizedVolatilityResult;
import com.qfae.volatility.model.VolatilitySurface;

public interface AnalyticsSnapshotRepository {
    void savePricing(PricingResult result);
    void savePricing(
            PricingResult result,
            PricingInput input,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    );
    void saveGreeks(GreeksCalculationResult result);
    void saveGreeks(
            GreeksCalculationResult result,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    );
    void saveLiquidity(LiquiditySnapshot snapshot);
    void saveRealizedVolatility(RealizedVolatilityResult result);
    void saveVolatilitySurface(VolatilitySurface surface);
    void saveOptionChain(OptionChainSnapshot snapshot);
}