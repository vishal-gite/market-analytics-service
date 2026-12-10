package com.marketanalytics.liquidity.model;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Encapsulates the structural, tick-size, and temporal quality evaluation of an instrument's order book.
 * Enforces all Section 12.6 quote quality rules and prevents confusing missing observations with zero liquidity.
 */
public record LiquidityQuality(
        LiquidityQualityStatus status,
        Set<LiquidityQualityFlag> flags,
        boolean twoSidedBookPresent,
        boolean bookCrossed,
        boolean bookLocked,
        boolean tickSizeAligned,
        boolean depthLevelsMonotonic,
        boolean quoteFresh,
        boolean depthFresh,
        boolean retainedPriorDepthUsed,
        Duration quoteAge,
        Duration depthAge,
        Duration maxAllowedQuoteAge,
        Duration maxAllowedDepthAge,
        String diagnosticMessage
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum LiquidityQualityStatus {
        VALID,
        PARTIAL_RETAINED_DEPTH,
        STALE,
        ONE_SIDED_BOOK,
        CROSSED_BOOK,
        LOCKED_BOOK,
        MISSING_DEPTH,
        ZERO_DEPTH,
        INVALID_DEPTH_STRUCTURE,
        NOT_APPLICABLE_FOR_INDEX
    }

    public enum LiquidityQualityFlag {
        VALID_TWO_SIDED_TOP_OF_BOOK,
        BID_PRICE_MISSING_OR_NON_POSITIVE,
        ASK_PRICE_MISSING_OR_NON_POSITIVE,
        ONE_SIDED_BID_ONLY,
        ONE_SIDED_ASK_ONLY,
        CROSSED_MARKET_ASK_LESS_THAN_BID,
        LOCKED_MARKET_ASK_EQUALS_BID,
        STALE_EXCHANGE_QUOTE_TIMESTAMP,
        STALE_ORDER_BOOK_DEPTH_TIMESTAMP,
        DEPTH_RETAINED_FROM_PRIOR_OBSERVATION,
        MISSING_ORDER_BOOK_DEPTH,
        ZERO_TOTAL_BOOK_QUANTITY,
        NEGATIVE_DEPTH_QUANTITY_DETECTED,
        NON_MONOTONIC_BID_OR_ASK_LEVELS,
        PRICE_NOT_TICK_SIZE_ALIGNED,
        INDEX_UNDERLYING_NO_ORDER_BOOK
    }

    public LiquidityQuality {
        Objects.requireNonNull(status, "status cannot be null");
        flags = flags != null ? Set.copyOf(flags) : Set.of();
        quoteAge = quoteAge != null ? quoteAge : Duration.ZERO;
        depthAge = depthAge != null ? depthAge : Duration.ZERO;
        maxAllowedQuoteAge = maxAllowedQuoteAge != null ? maxAllowedQuoteAge : Duration.ZERO;
        maxAllowedDepthAge = maxAllowedDepthAge != null ? maxAllowedDepthAge : Duration.ZERO;
    }

    public boolean isUsableForPricingAndSpread() {
        return (status == LiquidityQualityStatus.VALID
                || status == LiquidityQualityStatus.PARTIAL_RETAINED_DEPTH
                || status == LiquidityQualityStatus.LOCKED_BOOK)
                && twoSidedBookPresent
                && !bookCrossed;
    }

    public List<String> flagNames() {
        return flags.stream().map(Enum::name).sorted().toList();
    }
}