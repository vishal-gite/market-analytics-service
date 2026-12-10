package com.marketanalytics.pricing.iv;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.pricing.black76.ForwardPriceResolver;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BrentImpliedVolatilitySolverTest {

    private BlackScholesMertonModel model;
    private BrentImpliedVolatilitySolver solver;

    @BeforeEach
    void setUp() {
        model = new BlackScholesMertonModel();
        solver = new BrentImpliedVolatilitySolver(
                model,
                new ImpliedVolatilityBoundsValidator(),
                100,
                0.000001,
                0.0001,
                5.0
        );
    }

    @Test
    void calculatesBenchmarkCallPriceAndRecoversVolatility() {
        PricingInput unpriced = input(OptionContractMetadata.OptionType.CE, BigDecimal.ZERO, 1.0);
        BigDecimal premium = model.calculatePrice(unpriced, 0.20);
        assertEquals(10.4506, premium.doubleValue(), 0.0001);

        ImpliedVolatilityResult result = solver.solve(withMarketPrice(unpriced, premium));

        assertEquals(SolverConvergenceStatus.CONVERGED, result.status());
        assertEquals(0.20, result.impliedVolatility(), 0.0001);
        assertEquals(0.0, result.finalPriceResidual(), 0.000001);
    }

    @Test
    void recoversVolatilityForPutOption() {
        PricingInput unpriced = input(OptionContractMetadata.OptionType.PE, BigDecimal.ZERO, 1.0);
        BigDecimal premium = model.calculatePrice(unpriced, 0.35);

        ImpliedVolatilityResult result = solver.solve(withMarketPrice(unpriced, premium));

        assertEquals(SolverConvergenceStatus.CONVERGED, result.status());
        assertEquals(0.35, result.impliedVolatility(), 0.0001);
    }

    @Test
    void black76IvRoundTripUsesForwardPriceAndBlack76Bounds() {
        Black76Model black76 = new Black76Model(new ForwardPriceResolver());
        PricingInput unpriced = withForwardPrice(
                input(OptionContractMetadata.OptionType.CE, BigDecimal.ZERO, 1.0),
                new BigDecimal("100")
        );
        BigDecimal benchmarkPremium = black76.calculatePrice(unpriced, 0.20);
        assertEquals(7.5771, benchmarkPremium.doubleValue(), 0.0001);
        BigDecimal premium = black76.calculatePrice(unpriced, 0.27);

        ImpliedVolatilityResult result = solver.solve(
                withMarketPrice(unpriced, premium),
                PricingModelType.BLACK_76
        );

        assertEquals(SolverConvergenceStatus.CONVERGED, result.status());
        assertEquals(0.27, result.impliedVolatility(), 0.0001);
    }

    @Test
    void putCallParityHoldsWithDividendYieldAndPremiumOutsideBoundsIsRejected() {
        PricingInput callInput = new PricingInput(
                1L, "NIFTY", LocalDate.of(2026, 12, 31),
                new BigDecimal("100"), null, new BigDecimal("105"), BigDecimal.ZERO,
                null, null, OptionContractMetadata.OptionType.CE, 0.7, 0.04, 0.02,
                new BigDecimal("0.05"), "TEST"
        );
        PricingInput putInput = new PricingInput(
                1L, "NIFTY", LocalDate.of(2026, 12, 31),
                new BigDecimal("100"), null, new BigDecimal("105"), BigDecimal.ZERO,
                null, null, OptionContractMetadata.OptionType.PE, 0.7, 0.04, 0.02,
                new BigDecimal("0.05"), "TEST"
        );
        double volatility = 0.3;
        double call = model.calculatePrice(callInput, volatility).doubleValue();
        double put = model.calculatePrice(putInput, volatility).doubleValue();
        double parityRightSide = 100.0 * Math.exp(-0.02 * 0.7) - 105.0 * Math.exp(-0.04 * 0.7);

        assertEquals(parityRightSide, call - put, 0.0002);
        assertTrue(new ImpliedVolatilityBoundsValidator()
                .computeBounds(callInput).isPriceWithinBounds(BigDecimal.valueOf(call)));

        ImpliedVolatilityResult invalid = solver.solve(withMarketPrice(
                callInput, new BigDecimal("1000")
        ));
        assertEquals(SolverConvergenceStatus.OUT_OF_NO_ARBITRAGE_BOUNDS, invalid.status());
        assertFalse(invalid.isSuccess());
    }

    @Test
    void black76RejectsMissingForwardPrice() {
        ImpliedVolatilityResult result = solver.solve(
                input(OptionContractMetadata.OptionType.CE, new BigDecimal("10"), 1.0),
                PricingModelType.BLACK_76
        );

        assertEquals(SolverConvergenceStatus.INVALID_INPUT, result.status());
        assertFalse(result.isSuccess());
    }

    @Test
    void rejectsExpiredInputWithoutManufacturingAnIv() {
        ImpliedVolatilityResult result = solver.solve(input(OptionContractMetadata.OptionType.CE, new BigDecimal("10"), 0.0));

        assertEquals(SolverConvergenceStatus.INVALID_INPUT, result.status());
        assertFalse(result.isSuccess());
    }

    private static PricingInput input(
            OptionContractMetadata.OptionType optionType,
            BigDecimal marketPrice,
            double timeToExpiry
    ) {
        return new PricingInput(
                1L,
                "NIFTY",
                LocalDate.of(2026, 12, 31),
                new BigDecimal("100"),
                null,
                new BigDecimal("100"),
                marketPrice,
                null,
                null,
                optionType,
                timeToExpiry,
                0.05,
                0.0,
                new BigDecimal("0.05"),
                "TEST"
        );
    }

    private static PricingInput withMarketPrice(PricingInput input, BigDecimal marketPrice) {
        return copy(input, input.forwardPrice(), marketPrice);
    }

    private static PricingInput withForwardPrice(PricingInput input, BigDecimal forwardPrice) {
        return copy(input, forwardPrice, input.marketPrice());
    }

    private static PricingInput copy(PricingInput input, BigDecimal forwardPrice, BigDecimal marketPrice) {
        return new PricingInput(
                input.instrumentToken(),
                input.underlyingSymbol(),
                input.expiryDate(),
                input.spotPrice(),
                forwardPrice,
                input.strikePrice(),
                marketPrice,
                input.bidPrice(),
                input.askPrice(),
                input.optionType(),
                input.timeToExpiryYears(),
                input.riskFreeRate(),
                input.dividendYield(),
                input.tickSize(),
                input.priceSource()
        );
    }
}
