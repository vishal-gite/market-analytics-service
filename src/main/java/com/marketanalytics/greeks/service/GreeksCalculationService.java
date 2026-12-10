package com.marketanalytics.greeks.service;

import com.marketanalytics.greeks.calculator.BlackScholesGreeksCalculator;
import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.greeks.model.GreeksCalculationResult.GreeksCalculationStatus;
import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksConvention.RhoUnitConvention;
import com.marketanalytics.greeks.model.GreeksConvention.VegaUnitConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.greeks.model.OptionGreeks;
import com.marketanalytics.greeks.validation.GreeksSanityValidator;
import com.marketanalytics.greeks.validation.GreeksSanityValidator.GreeksValidationOutcome;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.pricing.carry.DividendYieldProvider;
import com.marketanalytics.pricing.carry.RiskFreeRateProvider;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;

/**
 * Primary application service for Module 6 (Greeks Engine).
 * Coordinates synchronized pricing inputs, analytical BSM Greek calculators, and domain sanity validation.
 */
@Service
public class GreeksCalculationService {

    private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");

    private final BlackScholesGreeksCalculator greeksCalculator;
    private final GreeksSanityValidator sanityValidator;
    private final InstrumentRegistryService instrumentRegistryService;
    private final RiskFreeRateProvider riskFreeRateProvider;
    private final DividendYieldProvider dividendYieldProvider;
    private final GreeksConvention configuredConvention;

    public GreeksCalculationService(
            BlackScholesGreeksCalculator greeksCalculator,
            GreeksSanityValidator sanityValidator,
            InstrumentRegistryService instrumentRegistryService,
            RiskFreeRateProvider riskFreeRateProvider,
            DividendYieldProvider dividendYieldProvider,
            @Value("${analytics.greeks.theta-day-count:365}") int thetaDayCount,
            @Value("${analytics.greeks.vega-unit:ONE_PERCENT_IV_POINT}") String vegaUnitName,
            @Value("${analytics.greeks.rho-unit:ONE_PERCENT_RATE_POINT}") String rhoUnitName
    ) {
        this.greeksCalculator = greeksCalculator;
        this.sanityValidator = sanityValidator;
        this.instrumentRegistryService = instrumentRegistryService;
        this.riskFreeRateProvider = riskFreeRateProvider;
        this.dividendYieldProvider = dividendYieldProvider;

        VegaUnitConvention vegaUnit = "UNIT_VOLATILITY".equalsIgnoreCase(vegaUnitName)
                ? VegaUnitConvention.UNIT_VOLATILITY
                : VegaUnitConvention.ONE_PERCENT_IV_POINT;
        RhoUnitConvention rhoUnit = "UNIT_RATE".equalsIgnoreCase(rhoUnitName)
                ? RhoUnitConvention.UNIT_RATE
                : RhoUnitConvention.ONE_PERCENT_RATE_POINT;

        this.configuredConvention = new GreeksConvention(
                thetaDayCount > 0 ? thetaDayCount : 365,
                vegaUnit,
                rhoUnit,
                1.0 / (365.0 * 24.0 * 60.0)
        );
    }

    /**
     * Computes validated OptionGreeks from a synchronized snapshot and its corresponding PricingResult.
     * Guarantees identical spot, rate, dividend yield, time-to-expiry, and market timestamps.
     */
    public GreeksCalculationResult calculateFromSnapshotAndPricing(
            SynchronizedMarketSnapshot snapshot,
            PricingResult pricingResult
    ) {
        if (snapshot == null || pricingResult == null) {
            return GreeksCalculationResult.rejected(
                    pricingResult != null ? pricingResult.instrumentToken() : 0L,
                    GreeksCalculationStatus.INVALID_INPUT,
                    null,
                    List.of("NULL_SNAPSHOT_OR_PRICING_RESULT"),
                    null,
                    null,
                    null,
                    "Cannot calculate Greeks: snapshot or pricingResult is null"
            );
        }

        OptionMarketState optionState = resolveOptionState(snapshot, pricingResult.instrumentToken());
        if (optionState == null || snapshot.underlyingState() == null) {
            return GreeksCalculationResult.rejected(
                    pricingResult.instrumentToken(),
                    GreeksCalculationStatus.INVALID_INPUT,
                    null,
                    List.of("MISSING_OPTION_OR_UNDERLYING_STATE_IN_SNAPSHOT"),
                    snapshot.marketAsOfTimestamp(),
                    snapshot.sourceEventTimestamp(),
                    snapshot.sourceReceivedTimestamp(),
                    "Option or Underlying state missing in SynchronizedMarketSnapshot"
            );
        }

        if (!pricingResult.hasValidIv()) {
            return GreeksCalculationResult.rejected(
                    pricingResult.instrumentToken(),
                    GreeksCalculationStatus.MISSING_VALID_IV,
                    null,
                    List.of("IV_NOT_CONVERGED:" + pricingResult.ivConvergenceStatus()),
                    snapshot.marketAsOfTimestamp(),
                    snapshot.sourceEventTimestamp(),
                    snapshot.sourceReceivedTimestamp(),
                    "Cannot compute Greeks because Implied Volatility did not converge (" + pricingResult.ivConvergenceStatus() + ")"
            );
        }

        var contract = optionState.contractMetadata();
        LocalDate valuationDate = snapshot.marketAsOfTimestamp().atZone(IST_ZONE).toLocalDate();
        double timeToExpiryYears = instrumentRegistryService.computeTimeToExpiryInYears(
                contract.expiryDate(),
                snapshot.marketAsOfTimestamp(),
                configuredConvention.thetaDayCountBasis()
        );
        double riskFreeRate = riskFreeRateProvider.getRiskFreeRate(valuationDate, snapshot.underlyingSymbol());
        double dividendYield = dividendYieldProvider.getDividendYield(valuationDate, snapshot.underlyingSymbol());

        BigDecimal forwardPrice = snapshot.primaryFuturesState() != null
                ? snapshot.primaryFuturesState().lastPrice()
                : null;

        GreeksInput greeksInput = new GreeksInput(
                contract.instrumentToken(),
                contract.identity(),
                contract.underlyingSymbol(),
                contract.expiryDate(),
                contract.optionType(),
                snapshot.underlyingState().spotPrice(),
                forwardPrice,
                contract.strikePrice(),
                timeToExpiryYears,
                riskFreeRate,
                dividendYield,
                pricingResult.impliedVolatility(),
                pricingResult.priceSource(),
                pricingResult.modelType(),
                configuredConvention,
                snapshot.marketAsOfTimestamp(),
                snapshot.sourceEventTimestamp(),
                snapshot.sourceReceivedTimestamp()
        );

        return calculateGreeks(greeksInput);
    }

    /**
     * Direct calculation entry point for a validated GreeksInput.
     */
    public GreeksCalculationResult calculateGreeks(GreeksInput input) {
        if (input == null) {
            return GreeksCalculationResult.rejected(
                    0L,
                    GreeksCalculationStatus.INVALID_INPUT,
                    null,
                    List.of("GREEKS_INPUT_NULL"),
                    null,
                    null,
                    null,
                    "GreeksInput cannot be null"
            );
        }

        // 1. Pre-calculation input & expiry singularity check
        GreeksValidationOutcome preCheck = sanityValidator.validateInputBeforeCalculation(input);
        if (!preCheck.valid()) {
            GreeksCalculationStatus rejectedStatus = preCheck.expiredAtMaturity()
                    ? GreeksCalculationStatus.EXPIRED_AT_MATURITY
                    : (preCheck.missingOrInvalidIv()
                    ? GreeksCalculationStatus.MISSING_VALID_IV
                    : GreeksCalculationStatus.INVALID_INPUT);

            return GreeksCalculationResult.rejected(
                    input.instrumentToken(),
                    rejectedStatus,
                    input,
                    preCheck.flags(),
                    input.marketAsOfTimestamp(),
                    input.sourceEventTimestamp(),
                    input.sourceReceivedTimestamp(),
                    "Pre-calculation validation failed: " + preCheck.flags()
            );
        }

        // 2. Analytical BSM Greeks computation
        OptionGreeks computedGreeks = greeksCalculator.calculateAnalytical(input);

        // 3. Post-calculation domain & finite sanity validation
        GreeksValidationOutcome postCheck = sanityValidator.validateCalculatedGreeks(input, computedGreeks);
        if (!postCheck.valid()) {
            return GreeksCalculationResult.rejected(
                    input.instrumentToken(),
                    GreeksCalculationStatus.INVALID_DOMAIN_BOUNDS,
                    input,
                    postCheck.flags(),
                    input.marketAsOfTimestamp(),
                    input.sourceEventTimestamp(),
                    input.sourceReceivedTimestamp(),
                    "Computed Greeks violated mathematical domain bounds: " + postCheck.flags()
            );
        }

        GreeksCalculationStatus finalStatus = (preCheck.nearExpiryProvisional() || postCheck.nearExpiryProvisional())
                ? GreeksCalculationStatus.NEAR_EXPIRY_PROVISIONAL
                : GreeksCalculationStatus.VALID;

        return new GreeksCalculationResult(
                input.instrumentToken(),
                finalStatus,
                computedGreeks,
                input,
                postCheck.flags(),
                input.marketAsOfTimestamp(),
                input.sourceEventTimestamp(),
                input.sourceReceivedTimestamp(),
                Instant.now(),
                null,
                "Option Greeks calculated and validated successfully"
        );
    }

    public GreeksConvention getConfiguredConvention() {
        return configuredConvention;
    }

    private OptionMarketState resolveOptionState(SynchronizedMarketSnapshot snapshot, long optionToken) {
        if (snapshot.primaryOptionState() != null && snapshot.primaryOptionState().instrumentToken() == optionToken) {
            return snapshot.primaryOptionState();
        }
        for (var pair : snapshot.alignedOptionChain()) {
            if (pair.callState() != null && pair.callState().instrumentToken() == optionToken) {
                return pair.callState();
            }
            if (pair.putState() != null && pair.putState().instrumentToken() == optionToken) {
                return pair.putState();
            }
        }
        return null;
    }
}