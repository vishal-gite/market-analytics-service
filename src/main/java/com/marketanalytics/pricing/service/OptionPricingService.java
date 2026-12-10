package com.marketanalytics.pricing.service;

import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.carry.DividendYieldProvider;
import com.marketanalytics.pricing.carry.RiskFreeRateProvider;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.pricing.iv.ImpliedVolatilityBoundsValidator;
import com.marketanalytics.pricing.iv.ImpliedVolatilityResult;
import com.marketanalytics.pricing.model.OptionPriceBounds;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;

@Service
public class OptionPricingService {

    private final BrentImpliedVolatilitySolver ivSolver;
    private final ImpliedVolatilityBoundsValidator boundsValidator;
    private final RiskFreeRateProvider rateProvider;
    private final DividendYieldProvider yieldProvider;
    private final InstrumentRegistryService instrumentRegistryService;
    private final PricingModelType configuredModelType;

    public OptionPricingService(
            BlackScholesMertonModel bsmModel,
            Black76Model black76Model,
            BrentImpliedVolatilitySolver ivSolver,
            ImpliedVolatilityBoundsValidator boundsValidator,
            RiskFreeRateProvider rateProvider,
            DividendYieldProvider yieldProvider,
            InstrumentRegistryService instrumentRegistryService,
            @Value("${analytics.pricing.model:BLACK_SCHOLES_MERTON}") String modelName
    ) {
        this.ivSolver = ivSolver;
        this.boundsValidator = boundsValidator;
        this.rateProvider = rateProvider;
        this.yieldProvider = yieldProvider;
        this.instrumentRegistryService = instrumentRegistryService;
        try {
            this.configuredModelType = PricingModelType.valueOf(modelName.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Unsupported analytics.pricing.model: " + modelName, e);
        }
    }

    public Optional<PricingResult> computeOptionPricing(
            SynchronizedMarketSnapshot snapshot,
            long optionToken
    ) {
        Optional<PricingInput> inputOptional = buildPricingInput(snapshot, optionToken);
        if (inputOptional.isEmpty()) {
            return Optional.empty();
        }

        PricingInput input = inputOptional.get();
        BigDecimal marketPrice = input.marketPrice();
        OptionPriceBounds bounds = boundsValidator.computeBounds(input, configuredModelType);
        boolean boundsValid = bounds.isPriceWithinBounds(marketPrice);

        ImpliedVolatilityResult ivRes = ivSolver.solve(input, configuredModelType);
        Double iv = ivRes.isSuccess() ? ivRes.impliedVolatility() : null;

        BigDecimal theoreticalPrice = null;
        Double vega = null;
        if (iv != null) {
            var valuation = BlackScholesFormula.prepare(BlackScholesFormula.Input.from(input, configuredModelType))
                    .evaluate(iv);
            theoreticalPrice = BigDecimal.valueOf(valuation.price()).setScale(4, java.math.RoundingMode.HALF_UP);
            if (valuation.greeks() != null) vega = valuation.greeks().vega();
        }

        return Optional.of(new PricingResult(
                optionToken,
                configuredModelType,
                theoreticalPrice,
                marketPrice,
                input.priceSource(),
                iv,
                ivRes.status(),
                ivRes.iterations(),
                vega,
                bounds,
                boundsValid,
                Instant.now(),
                snapshot.marketAsOfTimestamp()
        ));
    }

    public Optional<PricingInput> buildPricingInput(
            SynchronizedMarketSnapshot snapshot,
            long optionToken
    ) {
        if (snapshot == null || snapshot.underlyingState() == null) {
            return Optional.empty();
        }

        var primaryOption = snapshot.primaryOptionState();
        var contract = primaryOption != null && primaryOption.instrumentToken() == optionToken
                ? primaryOption.contractMetadata()
                : null;
        var optionState = contract != null ? primaryOption : null;

        if (optionState == null) {
            var pairMatch = snapshot.alignedOptionChain().stream()
                    .filter(pair -> (pair.callState() != null && pair.callState().instrumentToken() == optionToken)
                            || (pair.putState() != null && pair.putState().instrumentToken() == optionToken))
                    .findFirst();
            if (pairMatch.isEmpty()) {
                return Optional.empty();
            }

            var pair = pairMatch.get();
            boolean isCall = pair.callState() != null && pair.callState().instrumentToken() == optionToken;
            contract = isCall ? pair.callContract() : pair.putContract();
            optionState = isCall ? pair.callState() : pair.putState();
        }

        if (contract == null || optionState == null) {
            return Optional.empty();
        }

        BigDecimal spot = snapshot.underlyingSpotPrice().orElse(null);
        if (spot == null || spot.compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.empty();
        }

        LocalDate valDate = snapshot.marketAsOfTimestamp().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
        double r = rateProvider.getRiskFreeRate(valDate, snapshot.underlyingSymbol());
        double q = yieldProvider.getDividendYield(valDate, snapshot.underlyingSymbol());
        if (!Double.isFinite(r) || !Double.isFinite(q)) return Optional.empty();
        BigDecimal forward = snapshot.primaryFuturesState() != null
                && contract.expiryDate().equals(snapshot.primaryFuturesState().expiryDate())
                ? snapshot.primaryFuturesState().lastPrice()
                : null;
        if (configuredModelType == PricingModelType.BLACK_76
                && (forward == null || forward.compareTo(BigDecimal.ZERO) <= 0)) {
            return Optional.empty();
        }

        double t = instrumentRegistryService.computeTimeToExpiryInYears(
                contract.expiryDate(),
                snapshot.marketAsOfTimestamp(),
                365
        );

        BigDecimal bid = optionState.bestBidPrice();
        BigDecimal ask = optionState.bestAskPrice();
        if (bid == null || ask == null || bid.signum() <= 0 || bid.compareTo(ask) > 0) {
            return Optional.empty();
        }
        BigDecimal marketPrice = bid.add(ask).divide(BigDecimal.valueOf(2));
        BigDecimal representedMid = optionState.midPrice();
        if (representedMid != null && representedMid.compareTo(marketPrice) == 0) {
            marketPrice = representedMid;
        }

        PricingInput input = new PricingInput(
                optionToken,
                snapshot.underlyingSymbol(),
                contract.expiryDate(),
                spot,
                forward,
                contract.strikePrice(),
                marketPrice,
                optionState.bestBidPrice(),
                optionState.bestAskPrice(),
                contract.optionType(),
                t,
                r,
                q,
                contract.tickSize(),
                "MID_PRICE"
        );

        return Optional.of(input);
    }

    public String getPricingInputUnavailableDiagnostic(
            SynchronizedMarketSnapshot snapshot,
            OptionMarketState optionState
    ) {
        if (optionState == null) {
            return "Option contract state is unavailable";
        }
        if (snapshot == null || snapshot.underlyingState() == null) {
            return "Synchronized underlying state is unavailable";
        }

        BigDecimal spot = snapshot.underlyingSpotPrice().orElse(null);
        if (spot == null || spot.compareTo(BigDecimal.ZERO) <= 0) {
            return "Underlying spot price must be greater than zero";
        }

        if (configuredModelType == PricingModelType.BLACK_76) {
            var futures = snapshot.primaryFuturesState();
            if (futures == null
                    || futures.expiryDate() == null
                    || !futures.expiryDate().equals(optionState.expiryDate())
                    || futures.lastPrice() == null
                    || futures.lastPrice().compareTo(BigDecimal.ZERO) <= 0) {
                return "Black-76 pricing requires a positive futures price for the option's exact expiry";
            }
        }

        return "Required synchronized option pricing inputs are unavailable";
    }

    public PricingModelType getConfiguredModelType() {
        return configuredModelType;
    }
}
