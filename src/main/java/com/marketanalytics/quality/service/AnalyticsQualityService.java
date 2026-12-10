package com.marketanalytics.quality.service;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.liquidity.model.LiquidityQuality;
import com.marketanalytics.optionchain.model.ChainCompleteness;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.quality.completeness.OptionChainCompletenessEvaluator;
import com.marketanalytics.quality.model.DataCompletenessReport;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.quality.validator.GreeksValidator;
import com.marketanalytics.quality.validator.LiquidityValidator;
import com.marketanalytics.quality.validator.OptionChainValidator;
import com.marketanalytics.quality.validator.PricingInputValidator;
import com.marketanalytics.quality.validator.VolatilityValidator;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class AnalyticsQualityService {

    private final PricingInputValidator pricingValidator;
    private final GreeksValidator greeksValidator;
    private final VolatilityValidator volatilityValidator;
    private final OptionChainValidator optionChainValidator;
    private final LiquidityValidator liquidityValidator;
    private final OptionChainCompletenessEvaluator chainCompletenessEvaluator;

    public AnalyticsQualityService(
            PricingInputValidator pricingValidator,
            GreeksValidator greeksValidator,
            VolatilityValidator volatilityValidator,
            OptionChainValidator optionChainValidator,
            LiquidityValidator liquidityValidator,
            OptionChainCompletenessEvaluator chainCompletenessEvaluator
    ) {
        this.pricingValidator = pricingValidator;
        this.greeksValidator = greeksValidator;
        this.volatilityValidator = volatilityValidator;
        this.optionChainValidator = optionChainValidator;
        this.liquidityValidator = liquidityValidator;
        this.chainCompletenessEvaluator = chainCompletenessEvaluator;
    }

    public MetricQualityResult evaluatePricing(PricingInput input, boolean ivConverged) {
        return pricingValidator.validatePricing(input, ivConverged);
    }

    public MetricQualityResult evaluatePricing(
            PricingInput input,
            boolean ivConverged,
            PricingModelType modelType
    ) {
        return pricingValidator.validatePricing(input, ivConverged, modelType);
    }

    public MetricQualityResult evaluateGreeks(GreeksCalculationResult greeksResult) {
        return greeksValidator.validateGreeks(greeksResult);
    }

    public MetricQualityResult evaluateVolatilitySurface(VolatilitySurface surface) {
        return volatilityValidator.validateSurface(surface);
    }

    public MetricQualityResult evaluateOptionChainCompleteness(ChainCompleteness completeness) {
        return optionChainValidator.validateCompleteness(completeness);
    }

    public MetricQualityResult evaluateLiquidity(LiquidityQuality quality) {
        return liquidityValidator.validateLiquidity(quality);
    }

    public DataCompletenessReport buildChainCompletenessReport(String chainId, ChainCompleteness completeness) {
        return chainCompletenessEvaluator.evaluate(chainId, completeness);
    }
}