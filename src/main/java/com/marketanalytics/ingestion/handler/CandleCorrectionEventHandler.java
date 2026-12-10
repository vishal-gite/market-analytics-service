package com.marketanalytics.ingestion.handler;

import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.ingestion.model.IncomingMarketEvent;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleBarPayload;
import com.marketanalytics.ingestion.model.IncomingMarketEvent.CandleCorrectionPayload;
import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.marketanalytics.volatility.realized.RealizedVolatilityService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Processes {@code CANDLE_CORRECTED} events from Service 1 (G2/X2): a late-arriving tick
 * retroactively corrected an already-closed candle bucket.
 *
 * <p><b>Deliberately does NOT call {@code MarketStateService.applyClosedCandleObservation}.</b>
 * That path is latest-quote semantics guarded by an out-of-order recency check
 * ({@code UnderlyingStateUpdater} rejects any event whose timestamp is older than the
 * current state's timestamp). A correction to a historical bucket is by definition for a
 * bucket in the past relative to data that has typically already arrived, so routing it
 * through the live-quote path would either be silently dropped by the recency guard (the
 * common case) or, worse, incorrectly overwrite the *current* price with a stale
 * historical bucket's corrected close (the rare case where no newer data has arrived yet).
 *
 * <p>Instead, corrections are applied to {@link RealizedVolatilityService}'s per-bucket
 * timeline ({@code NavigableMap<Instant, OhlcBarObservation>} keyed by bucketStartTime),
 * which naturally supports idempotent, order-independent in-place correction: re-recording
 * a bar for the same bucketStartTime simply replaces the stale entry before any subsequent
 * volatility computation reads it. This correctly reconciles historical realized-volatility
 * inputs without corrupting live market state.
 */
@Component
public class CandleCorrectionEventHandler {

    private static final Logger log = LoggerFactory.getLogger(CandleCorrectionEventHandler.class);

    private final InstrumentRegistryService instrumentRegistryService;
    private final RealizedVolatilityService realizedVolatilityService;
    private final EventDeduplicationService deduplicationService;

    public CandleCorrectionEventHandler(
            InstrumentRegistryService instrumentRegistryService,
            RealizedVolatilityService realizedVolatilityService,
            EventDeduplicationService deduplicationService
    ) {
        this.instrumentRegistryService = instrumentRegistryService;
        this.realizedVolatilityService = realizedVolatilityService;
        this.deduplicationService = deduplicationService;
    }

    public EventProcessingResult handle(IncomingMarketEvent event) {
        CandleCorrectionPayload correction = event.candleCorrectionPayload();
        if (correction == null) {
            return EventProcessingResult.quarantinedToDlq(
                    event.eventId(),
                    event.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "CandleCorrectionPayload is null"
            );
        }

        try {
            InstrumentResolutionResult resolution =
                    instrumentRegistryService.resolveLiveTickInstrument(correction.instrumentToken());
            if (!resolution.isResolved()) {
                deduplicationService.markProcessedWithDefaultTtl(event.eventId());
                return EventProcessingResult.filtered(
                        event.eventId(),
                        correction.instrumentToken(),
                        event.sourceTopic(),
                        event.sourcePartition(),
                        event.sourceOffset(),
                        EventProcessingResult.ProcessingOutcomeStatus.QUARANTINED_UNKNOWN_INSTRUMENT,
                        resolution.diagnosticMessage()
                );
            }

            AnalyticsInstrument instrument = resolution.instrument();
            CandleBarPayload corrected = correction.correctedCandle();

            if (instrument instanceof UnderlyingMetadata underlying && !underlying.isVolatilityIndex()) {
                OhlcBarObservation correctedBarObs = new OhlcBarObservation(
                        corrected.instrumentToken(),
                        correction.timeFrameCode(),
                        corrected.bucketStartTime(),
                        corrected.bucketEndTime(),
                        corrected.open(),
                        corrected.high(),
                        corrected.low(),
                        corrected.close(),
                        corrected.volume(),
                        corrected.isClosed(),
                        corrected.isSynthetic()
                );
                boolean applied = realizedVolatilityService.recordCandleBar(underlying.underlyingSymbol(), correctedBarObs);
                log.info("Reconciled realized-volatility timeline for candle correction {} (token={}, tf={}, bucket={}, "
                                + "oldClose={}, newClose={}, reason={}, appliedToTimeline={})",
                        correction.correctionId(), correction.instrumentToken(), correction.timeFrameCode(),
                        correction.bucketStartTime(), correction.originalCandle().close(), corrected.close(),
                        correction.reason(), applied);
            } else {
                log.info("Recorded candle correction {} for non-underlying instrument token={}, tf={}, bucket={}, "
                                + "oldClose={}, newClose={}, reason={} (no realized-volatility timeline to reconcile)",
                        correction.correctionId(), correction.instrumentToken(), correction.timeFrameCode(),
                        correction.bucketStartTime(), correction.originalCandle().close(), corrected.close(),
                        correction.reason());
            }

            deduplicationService.markProcessedWithDefaultTtl(event.eventId());

            return EventProcessingResult.success(
                    event.eventId(),
                    correction.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "Processed candle correction " + correction.correctionId() + " for " + instrument.tradingSymbol()
            );

        } catch (Exception e) {
            log.error("Retryable failure while processing candle correction [eventId={}, correctionId={}, token={}]: {}",
                    event.eventId(), correction.correctionId(), correction.instrumentToken(), e.getMessage(), e);
            return EventProcessingResult.retryableFailure(
                    event.eventId(),
                    correction.instrumentToken(),
                    event.sourceTopic(),
                    event.sourcePartition(),
                    event.sourceOffset(),
                    "Exception during candle correction processing: " + e.getMessage()
            );
        }
    }
}
