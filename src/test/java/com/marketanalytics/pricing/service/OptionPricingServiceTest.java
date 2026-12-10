package com.marketanalytics.pricing.service;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.pricing.black76.Black76Model;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.carry.DividendYieldProvider;
import com.marketanalytics.pricing.carry.RiskFreeRateProvider;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.pricing.iv.ImpliedVolatilityBoundsValidator;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OptionPricingServiceTest {

    @Test
    void reportsSpecificBlack76MissingForwardAndInvalidSpotDiagnostics() {
        InstrumentRegistryService registry = mock(InstrumentRegistryService.class);
        OptionPricingService service = new OptionPricingService(
                new BlackScholesMertonModel(),
                mock(Black76Model.class),
                mock(BrentImpliedVolatilitySolver.class),
                new ImpliedVolatilityBoundsValidator(),
                mock(RiskFreeRateProvider.class),
                mock(DividendYieldProvider.class),
                registry,
                "BLACK_76"
        );
        OptionContractMetadata contract = mock(OptionContractMetadata.class);
        when(contract.expiryDate()).thenReturn(LocalDate.of(2026, 12, 31));
        OptionMarketState option = mock(OptionMarketState.class);
        when(option.contractMetadata()).thenReturn(contract);
        when(option.expiryDate()).thenReturn(LocalDate.of(2026, 12, 31));

        SynchronizedMarketSnapshot missingForward = mock(SynchronizedMarketSnapshot.class);
        when(missingForward.underlyingState())
                .thenReturn(mock(com.marketanalytics.marketstate.model.UnderlyingMarketState.class));
        when(missingForward.underlyingSpotPrice()).thenReturn(Optional.of(new BigDecimal("25000")));
        when(missingForward.primaryFuturesState()).thenReturn(null);

        assertEquals(
                "Black-76 pricing requires a positive futures price for the option's exact expiry",
                service.getPricingInputUnavailableDiagnostic(missingForward, option)
        );

        SynchronizedMarketSnapshot invalidSpot = mock(SynchronizedMarketSnapshot.class);
        when(invalidSpot.underlyingState())
                .thenReturn(mock(com.marketanalytics.marketstate.model.UnderlyingMarketState.class));
        when(invalidSpot.underlyingSpotPrice()).thenReturn(Optional.of(BigDecimal.ZERO));

        assertEquals(
                "Underlying spot price must be greater than zero",
                service.getPricingInputUnavailableDiagnostic(invalidSpot, option)
        );
    }

    @Test
    void buildsPricingInputFromPrimaryOptionStateWithoutAnAlignedChain() {
        long token = 12345L;
        Instant marketAsOf = Instant.parse("2026-11-10T09:30:00Z");
        LocalDate expiry = LocalDate.of(2026, 12, 31);

        InstrumentRegistryService registry = mock(InstrumentRegistryService.class);
        when(registry.computeTimeToExpiryInYears(expiry, marketAsOf, 365)).thenReturn(0.14);
        OptionPricingService service = new OptionPricingService(
                new BlackScholesMertonModel(),
                mock(Black76Model.class),
                mock(BrentImpliedVolatilitySolver.class),
                new ImpliedVolatilityBoundsValidator(),
                mock(RiskFreeRateProvider.class),
                mock(DividendYieldProvider.class),
                registry,
                "BLACK_SCHOLES_MERTON"
        );

        OptionContractMetadata contract = mock(OptionContractMetadata.class);
        when(contract.expiryDate()).thenReturn(expiry);
        when(contract.strikePrice()).thenReturn(new BigDecimal("25000"));
        when(contract.optionType()).thenReturn(OptionContractMetadata.OptionType.CE);
        when(contract.tickSize()).thenReturn(new BigDecimal("0.05"));

        OptionMarketState option = mock(OptionMarketState.class);
        when(option.instrumentToken()).thenReturn(token);
        when(option.contractMetadata()).thenReturn(contract);
        when(option.lastPrice()).thenReturn(new BigDecimal("240"));
        when(option.midPrice()).thenReturn(new BigDecimal("239.50"));
        when(option.bestBidPrice()).thenReturn(new BigDecimal("239"));
        when(option.bestAskPrice()).thenReturn(new BigDecimal("240"));

        SynchronizedMarketSnapshot snapshot = mock(SynchronizedMarketSnapshot.class);
        when(snapshot.underlyingState()).thenReturn(mock(com.marketanalytics.marketstate.model.UnderlyingMarketState.class));
        when(snapshot.alignedOptionChain()).thenReturn(List.of());
        when(snapshot.primaryOptionState()).thenReturn(option);
        when(snapshot.underlyingSpotPrice()).thenReturn(Optional.of(new BigDecimal("25000")));
        when(snapshot.marketAsOfTimestamp()).thenReturn(marketAsOf);
        when(snapshot.underlyingSymbol()).thenReturn("NIFTY");

        var result = service.buildPricingInput(snapshot, token);

        assertTrue(result.isPresent());
        assertEquals(token, result.get().instrumentToken());
        assertEquals(OptionContractMetadata.OptionType.CE, result.get().optionType());
        assertEquals(expiry, result.get().expiryDate());
        assertEquals(new BigDecimal("25000"), result.get().spotPrice());
        assertEquals(new BigDecimal("239.50"), result.get().marketPrice());
        assertEquals("MID_PRICE", result.get().priceSource());
    }
}
