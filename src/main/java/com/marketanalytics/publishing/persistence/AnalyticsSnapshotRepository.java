package com.marketanalytics.publishing.persistence;

import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.model.VolatilitySurface;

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