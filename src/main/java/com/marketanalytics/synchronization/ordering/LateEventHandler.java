package com.marketanalytics.synchronization.ordering;

import com.marketanalytics.synchronization.ordering.EventTimeOrderingService.OrderingClassification;
import com.marketanalytics.synchronization.ordering.EventTimeOrderingService.OrderingEvaluation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Determines the disposition of out-of-order late events and clock-drift anomalies.
 * Ensures late events never overwrite newer live state while permitting bounded historical reconciliation.
 */
@Component
public class LateEventHandler {

    private static final Logger log = LoggerFactory.getLogger(LateEventHandler.class);

    public enum LateEventAction {
        PROCESS_NORMALLY,
        ALLOW_HISTORICAL_RECONCILIATION_ONLY,
        DROP_EXPIRED_LATE_EVENT,
        QUARANTINE_FUTURE_DRIFT_EVENT
    }

    public record LateEventDecision(
            LateEventAction action,
            boolean allowLiveStateMutation,
            boolean allowHistoricalWindowUpdate,
            String diagnosticReason
    ) {}

    private final Duration lateReconciliationGraceWindow;
    private final AtomicLong lateWithinGraceCounter = new AtomicLong(0);
    private final AtomicLong droppedLateCounter = new AtomicLong(0);
    private final AtomicLong futureDriftCounter = new AtomicLong(0);

    public LateEventHandler(
            @Value("${analytics.synchronization.late-event-grace-window-ms:5000}") long graceWindowMs
    ) {
        this.lateReconciliationGraceWindow = Duration.ofMillis(Math.max(0L, graceWindowMs));
    }

    public LateEventDecision evaluate(OrderingEvaluation orderingEvaluation) {
        if (orderingEvaluation == null) {
            return new LateEventDecision(LateEventAction.DROP_EXPIRED_LATE_EVENT, false, false, "Null ordering evaluation");
        }

        OrderingClassification classification = orderingEvaluation.classification();
        if (classification == OrderingClassification.IN_ORDER
                || classification == OrderingClassification.SAME_TIMESTAMP_UPDATE) {
            return new LateEventDecision(
                    LateEventAction.PROCESS_NORMALLY,
                    true,
                    true,
                    "Event is chronological"
            );
        }

        if (classification == OrderingClassification.FUTURE_CLOCK_DRIFT) {
            long count = futureDriftCounter.incrementAndGet();
            log.warn("Quarantined future clock-drift event for token={} (drift={}ms, totalFutureDrift={})",
                    orderingEvaluation.instrumentToken(), orderingEvaluation.latenessOrDrift().toMillis(), count);
            return new LateEventDecision(
                    LateEventAction.QUARANTINE_FUTURE_DRIFT_EVENT,
                    false,
                    false,
                    "Event timestamp exceeds allowed future clock drift by " + orderingEvaluation.latenessOrDrift().toMillis() + "ms"
            );
        }

        // OUT_OF_ORDER_LATE
        Duration lateness = orderingEvaluation.latenessOrDrift();
        if (lateness.compareTo(lateReconciliationGraceWindow) <= 0) {
            lateWithinGraceCounter.incrementAndGet();
            return new LateEventDecision(
                    LateEventAction.ALLOW_HISTORICAL_RECONCILIATION_ONLY,
                    false, // Never overwrite newer live market state
                    true,  // Can still contribute to historical candle/window reconciliation
                    "Late event within grace window (" + lateness.toMillis() + "ms <= " + lateReconciliationGraceWindow.toMillis() + "ms)"
            );
        }

        long dropped = droppedLateCounter.incrementAndGet();
        if (dropped == 1 || dropped % 100 == 0) {
            log.debug("Dropped expired out-of-order event for token={} (lateness={}ms > grace={}ms, totalDropped={})",
                    orderingEvaluation.instrumentToken(), lateness.toMillis(), lateReconciliationGraceWindow.toMillis(), dropped);
        }
        return new LateEventDecision(
                LateEventAction.DROP_EXPIRED_LATE_EVENT,
                false,
                false,
                "Late event exceeded grace window (" + lateness.toMillis() + "ms > " + lateReconciliationGraceWindow.toMillis() + "ms)"
        );
    }

    public long getLateWithinGraceCount() {
        return lateWithinGraceCounter.get();
    }

    public long getDroppedLateCount() {
        return droppedLateCounter.get();
    }

    public long getFutureDriftCount() {
        return futureDriftCounter.get();
    }
}