package com.marketanalytics.publishing.persistence;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Service;

import java.util.Objects;

@Service
public class AnalyticsPersistenceService {

    private final AnalyticsSnapshotRepository repository;

    public AnalyticsPersistenceService(AnalyticsSnapshotRepository repository) {
        this.repository = repository;
    }

    public void persist(Object snapshot) {
        Objects.requireNonNull(snapshot, "snapshot cannot be null");
        if (snapshot instanceof PricingResult result) {
            repository.savePricing(result);
        } else if (snapshot instanceof GreeksCalculationResult result) {
            repository.saveGreeks(result);
        } else if (snapshot instanceof LiquiditySnapshot result) {
            repository.saveLiquidity(result);
        } else if (snapshot instanceof RealizedVolatilityResult result) {
            repository.saveRealizedVolatility(result);
        } else if (snapshot instanceof VolatilitySurface result) {
            repository.saveVolatilitySurface(result);
        } else if (snapshot instanceof OptionChainSnapshot result) {
            repository.saveOptionChain(result);
        } else {
            throw new IllegalArgumentException("Unsupported analytics snapshot type: " + snapshot.getClass().getName());
        }
    }

    public void persistPricing(
            PricingResult result,
            PricingInput input,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    ) {
        repository.savePricing(result, input, identity, quality, source);
    }

    public void persistGreeks(
            GreeksCalculationResult result,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    ) {
        repository.saveGreeks(result, identity, quality, source);
    }
}
