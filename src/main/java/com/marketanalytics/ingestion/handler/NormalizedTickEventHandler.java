package com.marketanalytics.ingestion.handler;

import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.DepthLevelPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.NormalizedTickPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.OrderBookDepthPayload;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerCoordinator;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.SourceTickType;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.MarketTimestampSource;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.marketstate.service.MarketStateService.StateMutationResult;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventAction;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventDecision;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Processes validated NormalizedTick events:
 * 1. Checks event-time ordering and late-arrival policy via Module 4.
 * 2. Maps all 14 tick fields including 5-level Bid/Ask OrderBookDepth into Module 3 (MarketStateService).
 * 3. Commits eventId to EventDeduplicationService only after state processing completes.
 */
@Component
public class NormalizedTickEventHandler {

    private static final Logger log = LoggerFactory.getLogger(NormalizedTickEventHandler.class);

    private final MarketStateService marketStateService;
    private final MarketSnapshotBuilder snapshotBuilder;
    private final EventDeduplicationService deduplicationService;
    private final AnalyticsTriggerCoordinator triggerCoordinator;

    public NormalizedTickEventHandler(
            MarketStateService marketStateService,
            MarketSnapshotBuilder snapshotBuilder,
            EventDeduplicationService deduplicationService,
            AnalyticsTriggerCoordinator triggerCoordinator
    ) {
        this.marketStateService = marketStateService;
        this.snapshotBuilder = snapshotBuilder;
        this.deduplicationService = deduplicationService;
        this.triggerCoordinator = triggerCoordinator;
    }

    public EventProcessingResult handle(IncomingMarketEvent event) {
        NormalizedTickPayload tick = event.tickPayload();
        if (tick == null) {
            return EventProcessingResult.quarantinedToDlq(
                    event.eventId(),
                    event.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "NormalizedTickPayload is null"
            );
        }

        try {
            // 1. Evaluate event-time watermark and out-of-order late arrival policy
            LateEventDecision orderingDecision = snapshotBuilder.evaluateEventOrdering(
                    tick.instrumentToken(),
                    null,
                    tick.effectiveMarketEventTimestamp(),
                    tick.systemIngressTimestamp()
            );

            if (!orderingDecision.allowLiveStateMutation()) {
                deduplicationService.markProcessedWithDefaultTtl(event.eventId());
                ProcessingOutcomeStatus filterStatus = orderingDecision.action() == LateEventAction.QUARANTINE_FUTURE_DRIFT_EVENT
                        ? ProcessingOutcomeStatus.QUARANTINED_INVALID_EVENT_TO_DLQ
                        : ProcessingOutcomeStatus.FILTERED_OUT_OF_ORDER_LATE_EVENT;
                return EventProcessingResult.filtered(
                        event.eventId(),
                        tick.instrumentToken(),
                        event.sourceTopic(),
                        event.sourcePartition(),
                        event.sourceOffset(),
                        filterStatus,
                        orderingDecision.diagnosticReason()
                );
            }

            // 2. Map 5-level Bid and Ask OrderBookDepth without losing a single level
            List<DepthLevel> mappedBids = mapDepthLevels(tick.marketDepth() != null ? tick.marketDepth().bids() : null);
            List<DepthLevel> mappedAsks = mapDepthLevels(tick.marketDepth() != null ? tick.marketDepth().asks() : null);
            SourceTickType resolvedTickType = inferSourceTickType(tick, mappedBids, mappedAsks);

            IncomingTickObservation observation = new IncomingTickObservation(
                    event.eventId(),
                    tick.instrumentToken(),
                    tick.exchangeTimestamp(),
                    tick.systemIngressTimestamp(),
                    tick.lastPrice(),
                    tick.lastTradedQuantity(),
                    tick.totalVolume(),
                    tick.averagePrice(),
                    tick.openInterest(),
                    tick.oiDayHigh(),
                    tick.oiDayLow(),
                    tick.totalBuyQuantity(),
                    tick.totalSellQuantity(),
                    mappedBids,
                    mappedAsks,
                    resolvedTickType,
                    MarketTimestampSource.valueOf(tick.timestampSource().name())
            );

            // 3. Apply state mutation in Module 3 (MarketStateService)
            StateMutationResult mutationResult = marketStateService.processTickObservation(observation);

            if (mutationResult.instrument() == null) {
                deduplicationService.markProcessedWithDefaultTtl(event.eventId());
                return EventProcessingResult.filtered(
                        event.eventId(),
                        tick.instrumentToken(),
                        event.sourceTopic(),
                        event.sourcePartition(),
                        event.sourceOffset(),
                        ProcessingOutcomeStatus.QUARANTINED_UNKNOWN_INSTRUMENT,
                        mutationResult.diagnosticMessage()
                );
            }

            // Persist scheduling before marking the source event complete; queue saturation must retry the tick.
            if (mutationResult.updated()
                    || (mutationResult.latestQuoteState() != null
                    && event.eventId().equals(mutationResult.latestQuoteState().lastProcessedEventId()))) {
                triggerCoordinator.onMarketStateUpdated(mutationResult.instrument(), observation);
            }

            // 4. Mark eventId as processed only after state handling and trigger admission succeed.
            deduplicationService.markProcessedWithDefaultTtl(event.eventId());

            return EventProcessingResult.success(
                    event.eventId(),
                    tick.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    mutationResult.diagnosticMessage()
            );

        } catch (Exception e) {
            log.error("Retryable failure while processing NormalizedTick [eventId={}, token={}]: {}",
                    event.eventId(), tick.instrumentToken(), e.getMessage(), e);
            return EventProcessingResult.retryableFailure(
                    event.eventId(),
                    tick.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "Exception during tick processing: " + e.getMessage()
            );
        }
    }

    private List<DepthLevel> mapDepthLevels(List<DepthLevelPayload> rawLevels) {
        if (rawLevels == null || rawLevels.isEmpty()) {
            return null;
        }
        List<DepthLevel> result = new ArrayList<>(rawLevels.size());
        for (int i = 0; i < rawLevels.size(); i++) {
            DepthLevelPayload raw = rawLevels.get(i);
            if (raw != null) {
                result.add(new DepthLevel(i + 1, raw.quantity(), raw.price(), raw.orderCount()));
            }
        }
        return result.isEmpty() ? null : List.copyOf(result);
    }

    private SourceTickType inferSourceTickType(
            NormalizedTickPayload tick,
            List<DepthLevel> bids,
            List<DepthLevel> asks
    ) {
        OrderBookDepthPayload depth = tick.marketDepth();
        if (depth != null && bids != null && !bids.isEmpty() && asks != null && !asks.isEmpty()) {
            return SourceTickType.FULL;
        }
        if (tick.totalVolume() != null || tick.averagePrice() != null || tick.lastTradedQuantity() != null) {
            return SourceTickType.QUOTE;
        }
        if (tick.exchangeTimestamp() != null && tick.openInterest() == null && tick.totalVolume() == null) {
            return SourceTickType.INDEX_QUOTE;
        }
        return SourceTickType.LTP;
    }
}