package com.marketanalytics.ingestion.handler;

import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.EventProcessingResult.ProcessingOutcomeStatus;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.marketanalytics.volatility.realized.RealizedVolatilityService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Processes validated 1m, 5m, 15m, and HTF CandleBar events from Service 1.
 * Strictly enforces Section 1.3 Blocker #3: filters out synthetic (isSynthetic=true) and unclosed candles
 * before updating MarketStateService (Module 3) and RealizedVolatilityService (Module 7).
 */
@Component
public class CandleEventHandler {

    private static final Logger log = LoggerFactory.getLogger(CandleEventHandler.class);

    private final InstrumentRegistryService instrumentRegistryService;
    private final MarketStateService marketStateService;
    private final RealizedVolatilityService realizedVolatilityService;
    private final EventDeduplicationService deduplicationService;

    public CandleEventHandler(
            InstrumentRegistryService instrumentRegistryService,
            MarketStateService marketStateService,
            RealizedVolatilityService realizedVolatilityService,
            EventDeduplicationService deduplicationService
    ) {
        this.instrumentRegistryService = instrumentRegistryService;
        this.marketStateService = marketStateService;
        this.realizedVolatilityService = realizedVolatilityService;
        this.deduplicationService = deduplicationService;
    }

    public EventProcessingResult handle(IncomingMarketEvent event) {
        CandleBarPayload candle = event.candlePayload();
        if (candle == null) {
            return EventProcessingResult.quarantinedToDlq(
                    event.eventId(),
                    event.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "CandleBarPayload is null"
            );
        }

        try {
            // 1. Mandatory Synthetic & Unclosed Candle Guard (Section 1.3 Blocker #3 & Section 24)
            if (!candle.isClosed() || candle.isSynthetic()) {
                deduplicationService.markProcessedWithDefaultTtl(event.eventId());
                String reason = candle.isSynthetic()
                        ? "Excluded synthetic candle (" + candle.timeFrameCode() + ") for token=" + candle.instrumentToken()
                        : "Excluded unclosed candle (" + candle.timeFrameCode() + ") for token=" + candle.instrumentToken();
                log.debug(reason);
                return EventProcessingResult.filtered(
                        event.eventId(),
                        candle.instrumentToken(),
                        event.sourceTopic(),
                        event.sourcePartition(),
                        event.sourceOffset(),
                        ProcessingOutcomeStatus.FILTERED_SYNTHETIC_OR_UNCLOSED_CANDLE,
                        reason
                );
            }

            // 2. Resolve instrument metadata from Module 2
            InstrumentResolutionResult resolution = instrumentRegistryService.resolveLiveTickInstrument(candle.instrumentToken());
            if (!resolution.isResolved()) {
                deduplicationService.markProcessedWithDefaultTtl(event.eventId());
                return EventProcessingResult.filtered(
                        event.eventId(),
                        candle.instrumentToken(),
                        event.sourceTopic(),
                        event.sourcePartition(),
                        event.sourceOffset(),
                        ProcessingOutcomeStatus.QUARANTINED_UNKNOWN_INSTRUMENT,
                        resolution.diagnosticMessage()
                );
            }

            AnalyticsInstrument instrument = resolution.instrument();

            // 3. If 1-minute real traded candle, update MarketStateService fallback/session OHLC
            if ("1m".equalsIgnoreCase(candle.timeFrameCode())) {
                marketStateService.applyClosedCandleObservation(
                        event.eventId(),
                        candle.instrumentToken(),
                        candle.bucketEndTime(),
                        candle.open(),
                        candle.high(),
                        candle.low(),
                        candle.close(),
                        candle.volume(),
                        candle.openInterest(),
                        candle.isClosed(),
                        candle.isSynthetic()
                );
            }

            // 4. If underlying spot index (NIFTY / BANKNIFTY), feed into RealizedVolatilityService (Module 7)
            if (instrument instanceof UnderlyingMetadata underlying && !underlying.isVolatilityIndex()) {
                OhlcBarObservation barObs = new OhlcBarObservation(
                        candle.instrumentToken(),
                        candle.timeFrameCode(),
                        candle.bucketStartTime(),
                        candle.bucketEndTime(),
                        candle.open(),
                        candle.high(),
                        candle.low(),
                        candle.close(),
                        candle.volume(),
                        candle.isClosed(),
                        candle.isSynthetic()
                );
                realizedVolatilityService.recordCandleBar(underlying.underlyingSymbol(), barObs);
            }

            // 5. Commit eventId to deduplication registry after processing succeeds
            deduplicationService.markProcessedWithDefaultTtl(event.eventId());

            return EventProcessingResult.success(
                    event.eventId(),
                    candle.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "Processed closed " + candle.timeFrameCode() + " candle for " + instrument.tradingSymbol()
            );

        } catch (Exception e) {
            log.error("Retryable failure while processing CandleBar [eventId={}, token={}, tf={}]: {}",
                    event.eventId(), candle.instrumentToken(), candle.timeFrameCode(), e.getMessage(), e);
            return EventProcessingResult.retryableFailure(
                    event.eventId(),
                    candle.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "Exception during candle processing: " + e.getMessage()
            );
        }
    }
}