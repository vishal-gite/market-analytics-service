package com.marketanalytics.marketstate.updater;

import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.IncomingTickObservation;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityFlag;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityStatus;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.SourceTickType;
import com.marketanalytics.marketstate.model.OptionMarketState;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptionStateUpdaterTest {

    private static final Instant BASE_TIME = Instant.parse("2026-11-10T09:30:00Z");
    private final OptionStateUpdater updater = new OptionStateUpdater(5_000);
    private final OptionContractMetadata metadata = OptionContractMetadata.createIndexOption(
            12001, UUID.randomUUID(), "NIFTY26NOV22000CE", "NIFTY",
            LocalDate.of(2026, 11, 26), new BigDecimal("22000"), OptionType.CE,
            "NFO", "NFO-OPT", 25, new BigDecimal("0.05"), true
    );

    @Test
    void oneSidedUpdateDoesNotRefreshOrPresentRetainedQuoteAsValid() {
        OptionMarketState valid = apply(null, tick(1, BASE_TIME, bids(), asks()));
        Instant originalDepthTime = valid.quoteState().lastValidDepthTimestamp();

        OptionMarketState updated = apply(valid, tick(2, BASE_TIME.plusSeconds(1), bids(), null));

        assertEquals(QuoteQualityStatus.ONE_SIDED_BOOK, updated.quoteState().quoteQualityStatus());
        assertEquals(originalDepthTime, updated.quoteState().lastValidDepthTimestamp());
        assertTrue(updated.quoteState().qualityFlags().contains(QuoteQualityFlag.ONE_SIDED_BID_ONLY));
        assertTrue(updated.quoteState().qualityFlags().contains(QuoteQualityFlag.DEPTH_RETAINED_FROM_PRIOR_TICK));
    }

    @Test
    void freshLtpDoesNotRefreshStaleBidAskTimestamp() {
        OptionMarketState valid = apply(null, tick(1, BASE_TIME, bids(), asks()));

        OptionMarketState updated = apply(valid, tick(2, BASE_TIME.plusSeconds(10), null, null));

        assertEquals(BASE_TIME, updated.quoteState().lastValidDepthTimestamp());
        assertFalse(updated.quoteState().isDepthFreshAt(BASE_TIME.plusSeconds(10), Duration.ofSeconds(3)));
        assertEquals(QuoteQualityStatus.VALID, updated.quoteState().quoteQualityStatus());
    }

    @Test
    void missingBidAndMissingAskAreBothRejectedAsOneSided() {
        OptionMarketState missingBid = apply(null, tick(1, BASE_TIME, null, asks()));
        OptionMarketState missingAsk = apply(null, tick(2, BASE_TIME, bids(), null));

        assertEquals(QuoteQualityStatus.ONE_SIDED_BOOK, missingBid.quoteState().quoteQualityStatus());
        assertTrue(missingBid.quoteState().qualityFlags().contains(QuoteQualityFlag.ONE_SIDED_ASK_ONLY));
        assertEquals(QuoteQualityStatus.ONE_SIDED_BOOK, missingAsk.quoteState().quoteQualityStatus());
        assertTrue(missingAsk.quoteState().qualityFlags().contains(QuoteQualityFlag.ONE_SIDED_BID_ONLY));
    }

    @Test
    void completeQuoteRestoresValidityAfterOneSidedUpdate() {
        OptionMarketState valid = apply(null, tick(1, BASE_TIME, bids(), asks()));
        OptionMarketState partial = apply(valid, tick(2, BASE_TIME.plusSeconds(1), bids(), null));

        OptionMarketState restored = apply(partial, tick(3, BASE_TIME.plusSeconds(2), bids(), asks()));

        assertEquals(QuoteQualityStatus.VALID, restored.quoteState().quoteQualityStatus());
        assertEquals(BASE_TIME.plusSeconds(2), restored.quoteState().lastValidDepthTimestamp());
        assertTrue(restored.quoteState().qualityFlags().contains(QuoteQualityFlag.FRESH_TWO_SIDED_QUOTE));
    }

    private OptionMarketState apply(OptionMarketState current, IncomingTickObservation tick) {
        var outcome = updater.applyTick(metadata, current, tick);
        assertTrue(outcome.stateUpdated(), outcome.reason());
        return outcome.updatedState();
    }

    private IncomingTickObservation tick(
            long eventSuffix,
            Instant time,
            List<DepthLevel> bidLevels,
            List<DepthLevel> askLevels
    ) {
        return new IncomingTickObservation(
                new UUID(0, eventSuffix),
                metadata.instrumentToken(),
                time,
                time,
                new BigDecimal("100"),
                null,
                100L + eventSuffix,
                null,
                500L,
                null,
                null,
                null,
                null,
                bidLevels,
                askLevels,
                SourceTickType.FULL
        );
    }

    private List<DepthLevel> bids() {
        return List.of(new DepthLevel(1, 10, new BigDecimal("99"), 1));
    }

    private List<DepthLevel> asks() {
        return List.of(new DepthLevel(1, 10, new BigDecimal("101"), 1));
    }
}
