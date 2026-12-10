package com.marketanalytics.quality.validator;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.pricing.iv.ImpliedVolatilityBoundsValidator;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.quality.model.AnalyticsQualityFlag;
import com.marketanalytics.quality.model.AnalyticsQualityStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PricingInputValidatorTest {

    private final PricingInputValidator validator =
            new PricingInputValidator(new ImpliedVolatilityBoundsValidator());

    @Test
    void checksNoArbitrageBoundsUsingTheSelectedPricingModel() {
        PricingInput input = new PricingInput(
                1L,
                "NIFTY",
                LocalDate.of(2026, 12, 31),
                new BigDecimal("40"),
                new BigDecimal("100"),
                new BigDecimal("50"),
                new BigDecimal("75"),
                new BigDecimal("74"),
                new BigDecimal("76"),
                OptionContractMetadata.OptionType.CE,
                1.0,
                0.0,
                0.0,
                new BigDecimal("0.05"),
                "MID_PRICE"
        );

        assertEquals(
                AnalyticsQualityStatus.VALID,
                validator.validatePricing(input, true, PricingModelType.BLACK_76).status()
        );
        assertEquals(
                AnalyticsQualityStatus.INVALID,
                validator.validatePricing(input, true, PricingModelType.BLACK_SCHOLES_MERTON).status()
        );
    }

    @Test
    void rejectsExpiredAndCrossedMarketInputs() {
        PricingInput expired = input(0.0, new BigDecimal("99"), new BigDecimal("101"));
        PricingInput crossed = input(0.5, new BigDecimal("102"), new BigDecimal("101"));

        assertEquals(
                AnalyticsQualityStatus.INVALID,
                validator.validatePricing(expired, true, PricingModelType.BLACK_SCHOLES_MERTON).status()
        );
        assertEquals(
                AnalyticsQualityStatus.INVALID,
                validator.validatePricing(crossed, true, PricingModelType.BLACK_SCHOLES_MERTON).status()
        );
    }

    @Test
    void rejectsOneSidedQuotesEvenWhenLastTradeIsWithinModelBounds() {
        PricingInput missingBid = input(0.5, null, new BigDecimal("101"));
        PricingInput missingAsk = input(0.5, new BigDecimal("99"), null);

        var bidResult = validator.validatePricing(missingBid, true, PricingModelType.BLACK_SCHOLES_MERTON);
        var askResult = validator.validatePricing(missingAsk, true, PricingModelType.BLACK_SCHOLES_MERTON);

        assertEquals(AnalyticsQualityStatus.INVALID, bidResult.status());
        assertTrue(bidResult.flags().contains(AnalyticsQualityFlag.MISSING_OPTION_BID_OR_ASK));
        assertEquals("Both option bid and ask prices are required for pricing", bidResult.diagnosticMessage());
        assertEquals(AnalyticsQualityStatus.INVALID, askResult.status());
        assertTrue(askResult.flags().contains(AnalyticsQualityFlag.MISSING_OPTION_BID_OR_ASK));
    }

    private static PricingInput input(double timeToExpiry, BigDecimal bid, BigDecimal ask) {
        return new PricingInput(
                1L,
                "NIFTY",
                LocalDate.of(2026, 12, 31),
                new BigDecimal("100"),
                null,
                new BigDecimal("100"),
                new BigDecimal("10"),
                bid,
                ask,
                OptionContractMetadata.OptionType.CE,
                timeToExpiry,
                0.05,
                0.0,
                new BigDecimal("0.05"),
                "MID_PRICE"
        );
    }
}
