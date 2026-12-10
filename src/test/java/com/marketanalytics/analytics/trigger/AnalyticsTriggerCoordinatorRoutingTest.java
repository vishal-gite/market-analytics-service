package com.marketanalytics.analytics.trigger;

import com.marketanalytics.api.model.OptionAnalyticsProcessingResult;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.FuturesContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.ResolutionStatus;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.SourceTickType;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.observability.tracing.NumericTraceIdAllocator;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.publishing.service.OptionAnalyticsProcessingService;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AnalyticsTriggerCoordinatorRoutingTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private CoordinatorFixture fixture;

    @AfterEach
    void closeCoordinator() {
        if (fixture != null) {
            fixture.coordinator.shutdown();
        }
        meters.close();
    }

    @Test
    void underlyingTicksRouteBySymbolAndIgnoreUnrelatedContracts() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 2, 8, 0);
        LocalDate expiry = LocalDate.now().plusDays(30);
        UnderlyingMetadata nifty = underlying(1001, "NIFTY");
        UnderlyingMetadata bankNifty = underlying(2001, "BANKNIFTY");
        OptionContractMetadata niftyOption = option(1101, "NIFTY", expiry);
        OptionContractMetadata bankOption = option(2101, "BANKNIFTY", expiry);
        OptionContractMetadata unrelated = option(2102, "BANKNIFTY", expiry);
        fixture.setUnderlying("NIFTY", List.of(niftyOption, unrelated), expiry);
        fixture.setUnderlying("BANKNIFTY", List.of(bankOption), expiry);
        fixture.resolve(niftyOption);
        fixture.resolve(bankOption);
        fixture.resolve(unrelated);

        fixture.coordinator.onMarketStateUpdated(nifty, tick(1001, 1));
        fixture.coordinator.onMarketStateUpdated(bankNifty, tick(2001, 2));

        verify(fixture.processing, timeout(2_000)).processOption(1101, null);
        verify(fixture.processing, timeout(2_000)).processOption(2101, null);
        verify(fixture.processing, never()).processOption(2102, null);
    }

    @Test
    void underlyingTicksOnlyScheduleContractsWithMatchingFreshOptionQuotes() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 2, 8, 0);
        LocalDate expiry = LocalDate.now().plusDays(30);
        UnderlyingMetadata nifty = underlying(1001, "NIFTY");
        OptionContractMetadata fresh = option(1101, "NIFTY", expiry);
        OptionContractMetadata missing = option(1102, "NIFTY", expiry);
        OptionContractMetadata stale = option(1103, "NIFTY", expiry);
        fixture.setUnderlying("NIFTY", List.of(fresh, missing, stale), expiry);
        fixture.resolve(fresh);
        fixture.resolve(missing);
        fixture.resolve(stale);
        fixture.setMissingOptionQuote(missing);
        fixture.setStaleOptionQuote(stale);

        MDC.put("traceId", "1234567890");
        MDC.put("traceparent", "00-000000000000000000000000499602d2-0123456789abcdef-01");
        MDC.put("tracestate", "vendor=value");
        try {
            fixture.coordinator.onMarketStateUpdated(nifty, tick(1001, 21));
        } finally {
            MDC.clear();
        }

        verify(fixture.processing, timeout(2_000)).processOption(fresh.instrumentToken(), null);
        verify(fixture.processing, never()).processOption(missing.instrumentToken(), null);
        verify(fixture.processing, never()).processOption(stale.instrumentToken(), null);
        verify(fixture.workRepository, times(1))
                .enqueue(eq(fresh.instrumentToken()), any(), any(), any(), any(), any(), any(),
                        eq("1234567890"),
                        eq("00-000000000000000000000000499602d2-0123456789abcdef-01"),
                        eq("vendor=value"));
    }

    @Test
    void optionTickRoutesOnlyItsContract() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 4, 0);
        LocalDate expiry = LocalDate.now().plusDays(30);
        OptionContractMetadata target = option(1101, "NIFTY", expiry);
        OptionContractMetadata unrelated = option(1102, "NIFTY", expiry);
        fixture.resolve(target);
        fixture.resolve(unrelated);

        fixture.coordinator.onMarketStateUpdated(target, tick(target.instrumentToken(), 3));

        verify(fixture.processing, timeout(2_000)).processOption(target.instrumentToken(), null);
        verify(fixture.processing, never()).processOption(unrelated.instrumentToken(), null);
    }

    @Test
    void black76FuturesTickRoutesOnlyOptionsWithItsExactExpiry() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_76, 1, 8, 0);
        LocalDate exactExpiry = LocalDate.now().plusDays(30);
        OptionContractMetadata exact = option(1101, "NIFTY", exactExpiry);
        OptionContractMetadata otherExpiry = option(1102, "NIFTY", exactExpiry.plusDays(7));
        OptionContractMetadata wrongUnderlying = option(2101, "BANKNIFTY", exactExpiry);
        FuturesContractMetadata future = FuturesContractMetadata.createIndexFuture(
                3001, UUID.randomUUID(), "NIFTY26FUT", "NIFTY", exactExpiry,
                "NFO", "NFO-FUT", 25, new BigDecimal("0.05"), true
        );
        fixture.setUnderlying("NIFTY", List.of(exact, otherExpiry, wrongUnderlying), exactExpiry);
        fixture.resolve(exact);
        fixture.resolve(otherExpiry);
        fixture.resolve(wrongUnderlying);

        fixture.coordinator.onMarketStateUpdated(future, tick(future.instrumentToken(), 4));

        verify(fixture.processing, timeout(2_000)).processOption(exact.instrumentToken(), null);
        verify(fixture.processing, never()).processOption(otherExpiry.instrumentToken(), null);
        verify(fixture.processing, never()).processOption(wrongUnderlying.instrumentToken(), null);
    }

    @Test
    void boundedQueueRejectsExcessWorkInsteadOfSilentlyDroppingIt() throws Exception {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 1, 0);
        LocalDate expiry = LocalDate.now().plusDays(30);
        UnderlyingMetadata nifty = underlying(1001, "NIFTY");
        UnderlyingMetadata bank = underlying(2001, "BANKNIFTY");
        UnderlyingMetadata finnifty = underlying(3001, "FINNIFTY");
        OptionContractMetadata niftyOption = option(1101, "NIFTY", expiry);
        OptionContractMetadata bankOption = option(2101, "BANKNIFTY", expiry);
        OptionContractMetadata finniftyOption = option(3101, "FINNIFTY", expiry);
        fixture.includeActiveUnderlyings(nifty, bank, finnifty);
        fixture.setUnderlying("NIFTY", List.of(niftyOption), expiry);
        fixture.setUnderlying("BANKNIFTY", List.of(bankOption), expiry);
        fixture.setUnderlying("FINNIFTY", List.of(finniftyOption), expiry);
        fixture.resolve(niftyOption);
        fixture.resolve(bankOption);
        fixture.resolve(finniftyOption);
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        doAnswer(invocation -> {
            firstStarted.countDown();
            assertTrue(releaseFirst.await(2, TimeUnit.SECONDS));
            return fixture.successResult;
        }).when(fixture.processing).processOption(niftyOption.instrumentToken(), null);

        fixture.coordinator.onMarketStateUpdated(nifty, tick(1001, 5));
        assertTrue(firstStarted.await(2, TimeUnit.SECONDS));
        fixture.coordinator.onMarketStateUpdated(bank, tick(2001, 6));

        assertThrows(IllegalStateException.class,
                () -> fixture.coordinator.onMarketStateUpdated(finnifty, tick(3001, 7)));
        verify(fixture.workRepository, times(3))
                .enqueue(anyLong(), any(), any(), any(), any(), any(), any(),
                        eq("1234567890"), isNull(), isNull());
        assertEquals(1, fixture.coordinator.queueDepth());
        assertEquals(2, fixture.coordinator.pendingContractCount());

        releaseFirst.countDown();
        verify(fixture.processing, timeout(2_000)).processOption(bankOption.instrumentToken(), null);
    }

    @Test
    void duplicatePendingWorkCoalescesAndNewerTickRunsAfterActiveCalculation() throws Exception {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 4, 0);
        OptionContractMetadata option = option(1101, "NIFTY", LocalDate.now().plusDays(30));
        fixture.resolve(option);
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                firstStarted.countDown();
                assertTrue(releaseFirst.await(2, TimeUnit.SECONDS));
            }
            return fixture.successResult;
        }).when(fixture.processing).processOption(option.instrumentToken(), null);

        fixture.coordinator.onMarketStateUpdated(option, tick(option.instrumentToken(), 8));
        assertTrue(firstStarted.await(2, TimeUnit.SECONDS));
        fixture.coordinator.onMarketStateUpdated(option, tick(option.instrumentToken(), 9));

        assertEquals(1, fixture.coordinator.pendingContractCount());
        assertEquals(1.0, meters.get("analytics.trigger.deduplicated").tag("reason", "OPTION_TICK").counter().count());
        releaseFirst.countDown();
        verify(fixture.processing, timeout(2_000).times(2))
                .processOption(option.instrumentToken(), null);
    }

    @Test
    void workerFailureIsRecordedAndPendingStateIsReleased() throws Exception {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 4, 0);
        OptionContractMetadata option = option(1101, "NIFTY", LocalDate.now().plusDays(30));
        fixture.resolve(option);
        CountDownLatch failed = new CountDownLatch(1);
        doAnswer(invocation -> {
            failed.countDown();
            throw new IllegalStateException("test calculation failure");
        }).when(fixture.processing).processOption(option.instrumentToken(), null);

        fixture.coordinator.onMarketStateUpdated(option, tick(option.instrumentToken(), 10));

        assertTrue(failed.await(2, TimeUnit.SECONDS));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (fixture.coordinator.pendingContractCount() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(0, fixture.coordinator.pendingContractCount());
        assertEquals(1.0, meters.get("analytics.trigger.calculation.failure").tag("reason", "OPTION_TICK").counter().count());
        verify(fixture.workRepository, timeout(2_000)).deferIfCurrent(any(), any(), any());
    }

    @Test
    void durablePendingWorkIsRecoveredAfterCoordinatorRecreation() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 4, 0);
        OptionContractMetadata option = option(1101, "NIFTY", LocalDate.now().plusDays(30));
        fixture.resolve(option);
        Instant eventTime = Instant.now();
        UUID eventId = UUID.randomUUID();
        when(fixture.workRepository.findAvailable(4)).thenReturn(List.of(new AnalyticsTriggerWorkRepository.WorkItem(
                option.instrumentToken(),
                option.masterVersionId(),
                option.identity().canonicalDerivativeKey(),
                option.underlyingSymbol(),
                eventId,
                eventTime,
                AnalyticsTriggerCoordinator.TriggerReason.OPTION_TICK,
                0
        )));

        fixture.coordinator.recoverDurableWork();

        verify(fixture.processing, timeout(2_000)).processOption(option.instrumentToken(), null);
        verify(fixture.workRepository, timeout(2_000)).markCompletedIfCurrent(any());
    }

    @Test
    void durableWorkWithoutFreshOptionQuoteIsObsoletedUntilNextOptionTick() {
        fixture = new CoordinatorFixture(PricingModelType.BLACK_SCHOLES_MERTON, 1, 4, 0);
        OptionContractMetadata option = option(1101, "NIFTY", LocalDate.now().plusDays(30));
        fixture.resolve(option);
        fixture.setMissingOptionQuote(option);
        AnalyticsTriggerWorkRepository.WorkItem item = new AnalyticsTriggerWorkRepository.WorkItem(
                option.instrumentToken(),
                option.masterVersionId(),
                option.identity().canonicalDerivativeKey(),
                option.underlyingSymbol(),
                UUID.randomUUID(),
                Instant.now(),
                AnalyticsTriggerCoordinator.TriggerReason.UNDERLYING_TICK,
                0
        );
        when(fixture.workRepository.findAvailable(4)).thenReturn(List.of(item));

        fixture.coordinator.recoverDurableWork();

        verify(fixture.workRepository).markObsoleteIfCurrent(
                eq(item),
                eq("No matching fresh option quote is available; a subsequent option tick will trigger calculation")
        );
        verify(fixture.processing, never()).processOption(option.instrumentToken(), null);
    }

    private static UnderlyingMetadata underlying(long token, String symbol) {
        return UnderlyingMetadata.createSpotIndex(
                token, UUID.randomUUID(), symbol, symbol, "NSE", new BigDecimal("0.05")
        );
    }

    private static OptionContractMetadata option(long token, String symbol, LocalDate expiry) {
        return OptionContractMetadata.createIndexOption(
                token, UUID.randomUUID(), symbol + expiry + "22000CE", symbol, expiry,
                new BigDecimal("22000"), OptionType.CE, "NFO", "NFO-OPT",
                25, new BigDecimal("0.05"), true
        );
    }

    private static IncomingTickObservation tick(long token, long id) {
        Instant now = Instant.now();
        return new IncomingTickObservation(
                new UUID(0, id), token, now, now, new BigDecimal("22000"), null, null,
                null, null, null, null, null, null, null, null, SourceTickType.LTP
        );
    }

    private final class CoordinatorFixture {
        private final InstrumentRegistryService registry = mock(InstrumentRegistryService.class);
        private final MarketStateService marketState = mock(MarketStateService.class);
        private final OptionAnalyticsProcessingService processing = mock(OptionAnalyticsProcessingService.class);
        private final OptionPricingService pricing = mock(OptionPricingService.class);
        private final StaleObservationPolicy policy = mock(StaleObservationPolicy.class);
        private final AnalyticsTriggerWorkRepository workRepository = mock(AnalyticsTriggerWorkRepository.class);
        private final NumericTraceIdAllocator traceIdAllocator = mock(NumericTraceIdAllocator.class);
        private final OptionAnalyticsProcessingResult successResult = new OptionAnalyticsProcessingResult(
                1L, true, SynchronizationStatus.SYNCHRONIZED_VALID, Instant.now(),
                null, null, true, null, null, false, "test result"
        );
        private final AnalyticsTriggerCoordinator coordinator;

        private CoordinatorFixture(PricingModelType model, int workers, int queueCapacity, int retries) {
            when(registry.getAllActiveInstruments()).thenReturn(List.of());
            when(pricing.getConfiguredModelType()).thenReturn(model);
            when(policy.getMaxUnderlyingSpotAge()).thenReturn(Duration.ofSeconds(5));
            when(policy.getMaxOptionQuoteAge()).thenReturn(Duration.ofSeconds(5));
            when(processing.processOption(anyLong(), isNull())).thenReturn(successResult);
            when(traceIdAllocator.nextId()).thenReturn("1234567890");
            coordinator = new AnalyticsTriggerCoordinator(
                    new AnalyticsTriggerProperties(
                            true, true, true, true, false,
                            100, 1, 0, workers, queueCapacity, 0, retries, 10, 1_000
                    ),
                    registry, marketState, processing, pricing, policy, workRepository, meters
            );
            coordinator.setTraceIdAllocator(traceIdAllocator);
        }

        private void setUnderlying(String symbol, List<OptionContractMetadata> chain, LocalDate expiry) {
            UnderlyingMarketState state = mock(UnderlyingMarketState.class);
            InstrumentQuoteState quote = mock(InstrumentQuoteState.class);
            when(state.spotPrice()).thenReturn(new BigDecimal("22000"));
            when(state.quoteState()).thenReturn(quote);
            when(quote.isFreshAt(any(Instant.class), eq(Duration.ofSeconds(5)))).thenReturn(true);
            when(marketState.getUnderlyingState(symbol)).thenReturn(Optional.of(state));
            when(registry.getAvailableOptionExpiries(symbol)).thenReturn(List.of(expiry));
            when(registry.getOptionChainContracts(symbol, expiry)).thenReturn(chain);
        }

        private void resolve(OptionContractMetadata option) {
            when(registry.resolveLiveTickInstrument(option.instrumentToken())).thenReturn(
                    new InstrumentResolutionResult(
                            option.instrumentToken(), ResolutionStatus.RESOLVED_ACTIVE, option, "active"
                    )
            );
            setFreshOptionQuote(option);
        }

        private void setFreshOptionQuote(OptionContractMetadata option) {
            OptionMarketState state = mock(OptionMarketState.class);
            when(state.identity()).thenReturn(option.identity());
            when(state.isFreshAt(any(Instant.class), eq(Duration.ofSeconds(5)))).thenReturn(true);
            when(marketState.getOptionStateByToken(option.instrumentToken())).thenReturn(Optional.of(state));
        }

        private void setMissingOptionQuote(OptionContractMetadata option) {
            when(marketState.getOptionStateByToken(option.instrumentToken())).thenReturn(Optional.empty());
        }

        private void setStaleOptionQuote(OptionContractMetadata option) {
            OptionMarketState state = mock(OptionMarketState.class);
            when(state.identity()).thenReturn(option.identity());
            when(state.isFreshAt(any(Instant.class), eq(Duration.ofSeconds(5)))).thenReturn(false);
            when(marketState.getOptionStateByToken(option.instrumentToken())).thenReturn(Optional.of(state));
        }

        private void includeActiveUnderlyings(UnderlyingMetadata... underlyings) {
            when(registry.getAllActiveInstruments()).thenReturn(List.of(underlyings));
        }
    }
}
