package com.marketanalytics.liquidity.freshness;

import com.marketanalytics.instrument.model.AnalyticsInstrument;
import com.marketanalytics.instrument.model.UnderlyingMetadata;
import com.marketanalytics.liquidity.model.LiquidityQuality;
import com.marketanalytics.liquidity.model.LiquidityQuality.LiquidityQualityFlag;
import com.marketanalytics.liquidity.model.LiquidityQuality.LiquidityQualityStatus;
import com.marketanalytics.marketstate.model.InstrumentQuoteState;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import com.marketanalytics.marketstate.model.InstrumentQuoteState.QuoteQualityFlag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Evaluates quote freshness, depth freshness, tick-size alignment, and order-book structural integrity
 * across all 9 rules defined in Section 12.6.
 */
@Component
public class QuoteStalenessCalculator {

    private final Duration maxAllowedQuoteAge;
    private final Duration maxAllowedDepthAge;

    public QuoteStalenessCalculator(
            @Value("${analytics.liquidity.max-quote-age-ms:5000}") long maxQuoteAgeMs,
            @Value("${analytics.liquidity.max-depth-age-ms:3000}") long maxDepthAgeMs
    ) {
        this.maxAllowedQuoteAge = Duration.ofMillis(Math.max(500L, maxQuoteAgeMs));
        this.maxAllowedDepthAge = Duration.ofMillis(Math.max(250L, maxDepthAgeMs));
    }

    public LiquidityQuality evaluate(
            AnalyticsInstrument instrument,
            InstrumentQuoteState quoteState,
            Instant evaluationTime
    ) {
        Instant effectiveEvalTime = evaluationTime != null ? evaluationTime : Instant.now();
        Set<LiquidityQualityFlag> flags = EnumSet.noneOf(LiquidityQualityFlag.class);

        // Section 24 Pitfall Guard: Index spot instruments do not have an order book; never mark as zero liquidity
        if (instrument instanceof UnderlyingMetadata und && !und.expectsOrderBookDepthInTick()) {
            flags.add(LiquidityQualityFlag.INDEX_UNDERLYING_NO_ORDER_BOOK);
            Instant obsTime = quoteState != null ? quoteState.effectiveMarketTimestamp() : effectiveEvalTime;
            Duration quoteAge = computeNonNegativeDuration(obsTime, effectiveEvalTime);
            boolean fresh = quoteAge.compareTo(maxAllowedQuoteAge) <= 0;
            if (!fresh) {
                flags.add(LiquidityQualityFlag.STALE_EXCHANGE_QUOTE_TIMESTAMP);
            }
            return new LiquidityQuality(
                    LiquidityQualityStatus.NOT_APPLICABLE_FOR_INDEX,
                    flags,
                    false,
                    false,
                    false,
                    true,
                    true,
                    fresh,
                    false,
                    false,
                    quoteAge,
                    Duration.ZERO,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "Index underlying spot does not carry order-book depth"
            );
        }

        if (quoteState == null) {
            flags.add(LiquidityQualityFlag.MISSING_ORDER_BOOK_DEPTH);
            return new LiquidityQuality(
                    LiquidityQualityStatus.MISSING_DEPTH,
                    flags,
                    false,
                    false,
                    false,
                    false,
                    false,
                    false,
                    false,
                    false,
                    Duration.ZERO,
                    Duration.ZERO,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "InstrumentQuoteState is null"
            );
        }

        // 1. Evaluate Quote Timestamp Freshness
        Instant quoteObsTime = quoteState.effectiveMarketTimestamp();
        Duration quoteAge = computeNonNegativeDuration(quoteObsTime, effectiveEvalTime);
        boolean quoteFresh = quoteAge.compareTo(maxAllowedQuoteAge) <= 0;
        if (!quoteFresh) {
            flags.add(LiquidityQualityFlag.STALE_EXCHANGE_QUOTE_TIMESTAMP);
        }

        // 2. Check if Order Book Depth is present
        List<DepthLevel> bids = quoteState.bidLevels();
        List<DepthLevel> asks = quoteState.askLevels();
        boolean hasDepthArrays = bids != null && !bids.isEmpty() && asks != null && !asks.isEmpty();

        if (!hasDepthArrays) {
            flags.add(LiquidityQualityFlag.MISSING_ORDER_BOOK_DEPTH);
            return new LiquidityQuality(
                    LiquidityQualityStatus.MISSING_DEPTH,
                    flags,
                    false,
                    false,
                    false,
                    true,
                    true,
                    quoteFresh,
                    false,
                    false,
                    quoteAge,
                    Duration.ZERO,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "Missing 5-level order book depth (e.g., LTP or QUOTE mode packet)"
            );
        }

        // 3. Evaluate Depth Timestamp Freshness & Retained Depth Flag
        boolean retainedDepth = quoteState.qualityFlags().contains(QuoteQualityFlag.DEPTH_RETAINED_FROM_PRIOR_TICK);
        if (retainedDepth) {
            flags.add(LiquidityQualityFlag.DEPTH_RETAINED_FROM_PRIOR_OBSERVATION);
        }

        Instant depthObsTime = quoteState.lastValidDepthTimestamp() != null
                ? quoteState.lastValidDepthTimestamp()
                : quoteObsTime;
        Duration depthAge = computeNonNegativeDuration(depthObsTime, effectiveEvalTime);
        boolean depthFresh = depthAge.compareTo(maxAllowedDepthAge) <= 0;
        if (!depthFresh) {
            flags.add(LiquidityQualityFlag.STALE_ORDER_BOOK_DEPTH_TIMESTAMP);
        }

        // 4. Inspect Best Bid & Best Ask (Rules: Bid > 0, Ask > 0, Ask >= Bid)
        DepthLevel b1 = bids.getFirst();
        DepthLevel a1 = asks.getFirst();

        boolean bid1Valid = b1 != null && b1.price() != null && b1.price().compareTo(BigDecimal.ZERO) > 0 && b1.quantity() > 0;
        boolean ask1Valid = a1 != null && a1.price() != null && a1.price().compareTo(BigDecimal.ZERO) > 0 && a1.quantity() > 0;

        if (!bid1Valid && !ask1Valid) {
            flags.add(LiquidityQualityFlag.BID_PRICE_MISSING_OR_NON_POSITIVE);
            flags.add(LiquidityQualityFlag.ASK_PRICE_MISSING_OR_NON_POSITIVE);
            flags.add(LiquidityQualityFlag.ZERO_TOTAL_BOOK_QUANTITY);
            return new LiquidityQuality(
                    LiquidityQualityStatus.ZERO_DEPTH,
                    flags,
                    false,
                    false,
                    false,
                    true,
                    true,
                    quoteFresh,
                    depthFresh,
                    retainedDepth,
                    quoteAge,
                    depthAge,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "Both best bid and best ask are empty/zero"
            );
        }

        if (bid1Valid && !ask1Valid) {
            flags.add(LiquidityQualityFlag.ASK_PRICE_MISSING_OR_NON_POSITIVE);
            flags.add(LiquidityQualityFlag.ONE_SIDED_BID_ONLY);
            return new LiquidityQuality(
                    LiquidityQualityStatus.ONE_SIDED_BOOK,
                    flags,
                    false,
                    false,
                    false,
                    true,
                    true,
                    quoteFresh,
                    depthFresh,
                    retainedDepth,
                    quoteAge,
                    depthAge,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "One-sided order book: Bid present, Ask missing/zero"
            );
        }

        if (!bid1Valid) {
            flags.add(LiquidityQualityFlag.BID_PRICE_MISSING_OR_NON_POSITIVE);
            flags.add(LiquidityQualityFlag.ONE_SIDED_ASK_ONLY);
            return new LiquidityQuality(
                    LiquidityQualityStatus.ONE_SIDED_BOOK,
                    flags,
                    false,
                    false,
                    false,
                    true,
                    true,
                    quoteFresh,
                    depthFresh,
                    retainedDepth,
                    quoteAge,
                    depthAge,
                    maxAllowedQuoteAge,
                    maxAllowedDepthAge,
                    "One-sided order book: Ask present, Bid missing/zero"
            );
        }

        // 5. Crossed and Locked Book Checks
        int askBidCmp = a1.price().compareTo(b1.price());
        boolean crossed = askBidCmp < 0;
        boolean locked = askBidCmp == 0;

        if (crossed) {
            flags.add(LiquidityQualityFlag.CROSSED_MARKET_ASK_LESS_THAN_BID);
        } else if (locked) {
            flags.add(LiquidityQualityFlag.LOCKED_MARKET_ASK_EQUALS_BID);
        } else {
            flags.add(LiquidityQualityFlag.VALID_TWO_SIDED_TOP_OF_BOOK);
        }

        // 6. Validate 5-level Monotonicity, Non-Negative Quantities & Tick-Size Alignment
        BigDecimal tickSize = instrument != null ? instrument.tickSize() : null;
        boolean monotonic = checkDepthMonotonicity(bids, asks, flags);
        boolean tickAligned = checkTickSizeAlignment(bids, asks, tickSize, flags);

        // 7. Determine Final LiquidityQualityStatus
        LiquidityQualityStatus finalStatus;
        String diagnostic;

        if (crossed) {
            finalStatus = LiquidityQualityStatus.CROSSED_BOOK;
            diagnostic = "Crossed order book detected: Ask (" + a1.price() + ") < Bid (" + b1.price() + ")";
        } else if (!monotonic) {
            finalStatus = LiquidityQualityStatus.INVALID_DEPTH_STRUCTURE;
            diagnostic = "Order book depth levels violate price monotonicity or non-negative quantity rules";
        } else if (!quoteFresh || !depthFresh) {
            finalStatus = LiquidityQualityStatus.STALE;
            diagnostic = "Quote or order-book depth exceeds freshness threshold (quoteAge=" + quoteAge.toMillis() + "ms, depthAge=" + depthAge.toMillis() + "ms)";
        } else if (locked) {
            finalStatus = LiquidityQualityStatus.LOCKED_BOOK;
            diagnostic = "Locked order book detected: Ask (" + a1.price() + ") == Bid (" + b1.price() + ")";
        } else if (retainedDepth) {
            finalStatus = LiquidityQualityStatus.PARTIAL_RETAINED_DEPTH;
            diagnostic = "Valid two-sided depth retained from prior full packet within freshness window";
        } else {
            finalStatus = LiquidityQualityStatus.VALID;
            diagnostic = "Fresh, valid 5-level two-sided order book";
        }

        return new LiquidityQuality(
                finalStatus,
                flags,
                true,
                crossed,
                locked,
                tickAligned,
                monotonic,
                quoteFresh,
                depthFresh,
                retainedDepth,
                quoteAge,
                depthAge,
                maxAllowedQuoteAge,
                maxAllowedDepthAge,
                diagnostic
        );
    }

    private boolean checkDepthMonotonicity(
            List<DepthLevel> bids,
            List<DepthLevel> asks,
            Set<LiquidityQualityFlag> flags
    ) {
        boolean valid = true;

        BigDecimal prevBidPrice = null;
        for (DepthLevel b : bids) {
            if (b == null) continue;
            if (b.quantity() < 0 || b.orderCount() < 0) {
                flags.add(LiquidityQualityFlag.NEGATIVE_DEPTH_QUANTITY_DETECTED);
                valid = false;
            }
            if (b.isPopulated()) {
                if (prevBidPrice != null && b.price().compareTo(prevBidPrice) > 0) {
                    flags.add(LiquidityQualityFlag.NON_MONOTONIC_BID_OR_ASK_LEVELS);
                    valid = false;
                }
                prevBidPrice = b.price();
            }
        }

        BigDecimal prevAskPrice = null;
        for (DepthLevel a : asks) {
            if (a == null) continue;
            if (a.quantity() < 0 || a.orderCount() < 0) {
                flags.add(LiquidityQualityFlag.NEGATIVE_DEPTH_QUANTITY_DETECTED);
                valid = false;
            }
            if (a.isPopulated()) {
                if (prevAskPrice != null && a.price().compareTo(prevAskPrice) < 0) {
                    flags.add(LiquidityQualityFlag.NON_MONOTONIC_BID_OR_ASK_LEVELS);
                    valid = false;
                }
                prevAskPrice = a.price();
            }
        }

        return valid;
    }

    private boolean checkTickSizeAlignment(
            List<DepthLevel> bids,
            List<DepthLevel> asks,
            BigDecimal tickSize,
            Set<LiquidityQualityFlag> flags
    ) {
        if (tickSize == null || tickSize.compareTo(BigDecimal.ZERO) <= 0) {
            return true;
        }
        for (DepthLevel b : bids) {
            if (b != null && b.isPopulated() && !isMultipleOfTick(b.price(), tickSize)) {
                flags.add(LiquidityQualityFlag.PRICE_NOT_TICK_SIZE_ALIGNED);
                return false;
            }
        }
        for (DepthLevel a : asks) {
            if (a != null && a.isPopulated() && !isMultipleOfTick(a.price(), tickSize)) {
                flags.add(LiquidityQualityFlag.PRICE_NOT_TICK_SIZE_ALIGNED);
                return false;
            }
        }
        return true;
    }

    private boolean isMultipleOfTick(BigDecimal price, BigDecimal tickSize) {
        BigDecimal remainder = price.remainder(tickSize).abs();
        return remainder.compareTo(new BigDecimal("0.0001")) <= 0
                || tickSize.subtract(remainder).abs().compareTo(new BigDecimal("0.0001")) <= 0;
    }

    private Duration computeNonNegativeDuration(Instant start, Instant end) {
        if (start == null || end == null) {
            return Duration.ZERO;
        }
        Duration d = Duration.between(start, end);
        return d.isNegative() ? Duration.ZERO : d;
    }
}