package com.marketanalytics.ingestion.handler;

import com.marketanalytics.analytics.trigger.AnalyticsTriggerCoordinator;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerProperties;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerWorkRepository;
import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.EnvelopeMetadata;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.NormalizedTickPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamEventType;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.UpstreamTimestampSource;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.ResolutionStatus;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.publishing.service.OptionAnalyticsProcessingService;
import com.marketanalytics.api.model.OptionAnalyticsProcessingResult;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.marketstate.service.MarketStateService.StateMutationResult;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventAction;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventDecision;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class NormalizedTickEventHandlerTest {

    @Test
    void admitsAutomaticTriggerBeforeMarkingAcceptedEventProcessed() {
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        EventDeduplicationService deduplicationService = mock(EventDeduplicationService.class);
        AnalyticsTriggerCoordinator triggerCoordinator = mock(AnalyticsTriggerCoordinator.class);
        UUID eventId = UUID.randomUUID();
        UUID masterVersion = UUID.randomUUID();
        Instant eventTime = Instant.parse("2026-11-10T09:30:00Z");
        NormalizedTickPayload payload = new NormalizedTickPayload(
                1001, eventTime, new BigDecimal("22000"), null, null, null,
                null, null, null, eventTime, UpstreamTimestampSource.EXCHANGE_WIRE,
                null, null, null
        );
        IncomingMarketEvent event = new IncomingMarketEvent(
                new EnvelopeMetadata(eventId, UpstreamEventType.TICK_NORMALIZED, "TICK_NORMALIZED",
                        1, 1001, null, null, eventTime),
                "marketdata.ticks.normalized", 0, 7, "1001", eventTime,
                null, payload, null, null, null
        );
        UnderlyingMetadata instrument = UnderlyingMetadata.createSpotIndex(
                1001, masterVersion, "NIFTY", "NIFTY", "NSE", new BigDecimal("0.05")
        );
        when(snapshotBuilder.evaluateEventOrdering(1001, null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(LateEventAction.PROCESS_NORMALLY, true, true, "chronological"));
        when(marketStateService.processTickObservation(org.mockito.ArgumentMatchers.any()))
                .thenReturn(new StateMutationResult(1001, true, instrument, null, "updated"));

        NormalizedTickEventHandler handler = new NormalizedTickEventHandler(
                marketStateService, snapshotBuilder, deduplicationService, triggerCoordinator
        );

        var result = handler.handle(event);

        assertTrue(result.shouldCommitOffset());
        ArgumentCaptor<IncomingTickObservation> observationCaptor =
                ArgumentCaptor.forClass(IncomingTickObservation.class);
        verify(marketStateService).processTickObservation(observationCaptor.capture());
        assertEquals(com.marketanalytics.marketstate.model.InstrumentQuoteState.MarketTimestampSource.EXCHANGE_WIRE,
                observationCaptor.getValue().timestampSource());
        InOrder order = inOrder(triggerCoordinator, deduplicationService);
        order.verify(triggerCoordinator).onMarketStateUpdated(
                org.mockito.ArgumentMatchers.eq(instrument),
                org.mockito.ArgumentMatchers.any()
        );
        order.verify(deduplicationService).markProcessedWithDefaultTtl(eventId);
        verifyNoMoreInteractions(triggerCoordinator, deduplicationService);
    }

    @Test
    void outOfOrderEventDoesNotMutateLiveMarketState() {
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        EventDeduplicationService deduplicationService = mock(EventDeduplicationService.class);
        AnalyticsTriggerCoordinator triggerCoordinator = mock(AnalyticsTriggerCoordinator.class);
        IncomingMarketEvent event = event(1001, 24);
        Instant eventTime = event.tickPayload().effectiveMarketEventTimestamp();
        when(snapshotBuilder.evaluateEventOrdering(1001, null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(
                        LateEventAction.ALLOW_HISTORICAL_RECONCILIATION_ONLY,
                        false,
                        true,
                        "out of order"
                ));

        var result = new NormalizedTickEventHandler(
                marketStateService, snapshotBuilder, deduplicationService, triggerCoordinator
        ).handle(event);

        assertEquals(com.marketanalytics.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus.FILTERED_OUT_OF_ORDER_LATE_EVENT,
                result.status());
        verify(marketStateService, never()).processTickObservation(org.mockito.ArgumentMatchers.any());
        verify(triggerCoordinator, never()).onMarketStateUpdated(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verify(deduplicationService).markProcessedWithDefaultTtl(event.eventId());
    }

    @Test
    void marketStateFailureDoesNotScheduleOrMarkEventProcessed() {
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        EventDeduplicationService deduplicationService = mock(EventDeduplicationService.class);
        AnalyticsTriggerCoordinator triggerCoordinator = mock(AnalyticsTriggerCoordinator.class);
        IncomingMarketEvent event = event(1001, 21);
        Instant eventTime = event.tickPayload().effectiveMarketEventTimestamp();
        when(snapshotBuilder.evaluateEventOrdering(1001, null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(LateEventAction.PROCESS_NORMALLY, true, true, "chronological"));
        when(marketStateService.processTickObservation(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new IllegalStateException("state update failed"));

        NormalizedTickEventHandler handler = new NormalizedTickEventHandler(
                marketStateService, snapshotBuilder, deduplicationService, triggerCoordinator
        );

        var result = handler.handle(event);

        assertEquals(com.marketanalytics.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus.RETRYABLE_PROCESSING_FAILURE,
                result.status());
        verify(triggerCoordinator, never()).onMarketStateUpdated(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verify(deduplicationService, never()).markProcessedWithDefaultTtl(event.eventId());
    }

    @Test
    void unknownInstrumentIsFilteredAndNeverScheduled() {
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        EventDeduplicationService deduplicationService = mock(EventDeduplicationService.class);
        AnalyticsTriggerCoordinator triggerCoordinator = mock(AnalyticsTriggerCoordinator.class);
        IncomingMarketEvent event = event(9999, 22);
        Instant eventTime = event.tickPayload().effectiveMarketEventTimestamp();
        when(snapshotBuilder.evaluateEventOrdering(9999, null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(LateEventAction.PROCESS_NORMALLY, true, true, "chronological"));
        when(marketStateService.processTickObservation(org.mockito.ArgumentMatchers.any()))
                .thenReturn(new StateMutationResult(9999, false, null, null, "unknown instrument"));

        NormalizedTickEventHandler handler = new NormalizedTickEventHandler(
                marketStateService, snapshotBuilder, deduplicationService, triggerCoordinator
        );

        var result = handler.handle(event);

        assertEquals(com.marketanalytics.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus.QUARANTINED_UNKNOWN_INSTRUMENT,
                result.status());
        verify(triggerCoordinator, never()).onMarketStateUpdated(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verify(deduplicationService).markProcessedWithDefaultTtl(event.eventId());
    }

    @Test
    void successfulHandlerMutationReachesRealBoundedCoordinatorAndProcessingService() {
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        EventDeduplicationService deduplicationService = mock(EventDeduplicationService.class);
        InstrumentRegistryService registry = mock(InstrumentRegistryService.class);
        OptionAnalyticsProcessingService processingService = mock(OptionAnalyticsProcessingService.class);
        OptionPricingService pricingService = mock(OptionPricingService.class);
        StaleObservationPolicy freshnessPolicy = mock(StaleObservationPolicy.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        UUID version = UUID.randomUUID();
        OptionContractMetadata option = OptionContractMetadata.createIndexOption(
                12001, version, "NIFTY26NOV22000CE", "NIFTY", LocalDate.now().plusDays(30),
                new BigDecimal("22000"), OptionType.CE, "NFO", "NFO-OPT",
                25, new BigDecimal("0.05"), true
        );
        IncomingMarketEvent event = event(option.instrumentToken(), 31);
        Instant eventTime = event.tickPayload().effectiveMarketEventTimestamp();
        when(snapshotBuilder.evaluateEventOrdering(option.instrumentToken(), null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(LateEventAction.PROCESS_NORMALLY, true, true, "chronological"));
        when(marketStateService.processTickObservation(org.mockito.ArgumentMatchers.any()))
                .thenReturn(new StateMutationResult(option.instrumentToken(), true, option, null, "updated"));
        OptionMarketState optionState = mock(OptionMarketState.class);
        when(optionState.identity()).thenReturn(option.identity());
        when(optionState.isFreshAt(org.mockito.ArgumentMatchers.any(Instant.class),
                org.mockito.ArgumentMatchers.eq(Duration.ofSeconds(5)))).thenReturn(true);
        when(marketStateService.getOptionStateByToken(option.instrumentToken()))
                .thenReturn(Optional.of(optionState));
        when(registry.getAllActiveInstruments()).thenReturn(List.of());
        when(registry.resolveLiveTickInstrument(option.instrumentToken())).thenReturn(
                new InstrumentResolutionResult(
                        option.instrumentToken(), ResolutionStatus.RESOLVED_ACTIVE, option, "active"
                )
        );
        when(pricingService.getConfiguredModelType()).thenReturn(PricingModelType.BLACK_SCHOLES_MERTON);
        when(freshnessPolicy.getMaxUnderlyingSpotAge()).thenReturn(Duration.ofSeconds(5));
        when(freshnessPolicy.getMaxOptionQuoteAge()).thenReturn(Duration.ofSeconds(5));
        when(processingService.processOption(anyLong(), isNull())).thenReturn(
                new OptionAnalyticsProcessingResult(
                        option.instrumentToken(), true, SynchronizationStatus.SYNCHRONIZED_VALID,
                        eventTime, null, null, true, null, null, false, "processed"
                )
        );
        AnalyticsTriggerCoordinator realCoordinator = new AnalyticsTriggerCoordinator(
                new AnalyticsTriggerProperties(true, true, true, true, false,
                        20, 1, 0, 1, 4, 0, 0, 0, 1_000),
                registry, marketStateService, processingService, pricingService, freshnessPolicy,
                mock(AnalyticsTriggerWorkRepository.class), meterRegistry
        );
        NormalizedTickEventHandler handler = new NormalizedTickEventHandler(
                marketStateService, snapshotBuilder, deduplicationService, realCoordinator
        );

        try {
            assertTrue(handler.handle(event).shouldCommitOffset());
            verify(processingService, timeout(2_000)).processOption(option.instrumentToken(), null);
            verify(deduplicationService).markProcessedWithDefaultTtl(event.eventId());
        } finally {
            realCoordinator.shutdown();
            meterRegistry.close();
        }
    }

    private IncomingMarketEvent event(long token, long offset) {
        UUID eventId = UUID.randomUUID();
        Instant eventTime = Instant.parse("2026-11-10T09:30:00Z");
        NormalizedTickPayload payload = new NormalizedTickPayload(
                token, eventTime, new BigDecimal("22000"), null, null, null,
                null, null, null, eventTime, UpstreamTimestampSource.EXCHANGE_WIRE,
                null, null, null
        );
        return new IncomingMarketEvent(
                new EnvelopeMetadata(eventId, UpstreamEventType.TICK_NORMALIZED, "TICK_NORMALIZED",
                        1, token, null, null, eventTime),
                "marketdata.ticks.normalized", 0, offset, Long.toString(token), eventTime,
                null, payload, null, null, null
        );
    }
}
