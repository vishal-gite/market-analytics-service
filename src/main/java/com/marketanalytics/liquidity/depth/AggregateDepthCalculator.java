package com.marketanalytics.liquidity.depth;

import com.marketanalytics.marketstate.model.InstrumentQuoteState.DepthLevel;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Aggregates quantities, order counts, and populated level counts across the 5-level Order Book Depth.
 */
@Component
public class AggregateDepthCalculator {

    public record AggregatedDepthSummary(
            BigDecimal bestBidPrice,
            Integer bestBidQuantity,
            Integer bestBidOrders,
            BigDecimal bestAskPrice,
            Integer bestAskQuantity,
            Integer bestAskOrders,
            Long fiveLevelBidQuantity,
            Long fiveLevelAskQuantity,
            Integer fiveLevelBidOrders,
            Integer fiveLevelAskOrders,
            int populatedBidLevels,
            int populatedAskLevels
    ) {}

    public AggregatedDepthSummary summarize(List<DepthLevel> bidLevels, List<DepthLevel> askLevels) {
        if ((bidLevels == null || bidLevels.isEmpty()) && (askLevels == null || askLevels.isEmpty())) {
            return new AggregatedDepthSummary(
                    null, null, null,
                    null, null, null,
                    null, null, null, null,
                    0, 0
            );
        }

        BigDecimal bestBidPrice = null;
        Integer bestBidQty = null;
        Integer bestBidOrders = null;
        long totalBidQty = 0L;
        int totalBidOrders = 0;
        int popBids = 0;

        if (bidLevels != null && !bidLevels.isEmpty()) {
            DepthLevel b1 = bidLevels.getFirst();
            if (b1 != null && b1.isPopulated()) {
                bestBidPrice = b1.price();
                bestBidQty = b1.quantity();
                bestBidOrders = b1.orderCount();
            }
            int limit = Math.min(5, bidLevels.size());
            for (int i = 0; i < limit; i++) {
                DepthLevel lvl = bidLevels.get(i);
                if (lvl != null && lvl.isPopulated()) {
                    popBids++;
                    totalBidQty += lvl.quantity();
                    totalBidOrders += Math.max(0, lvl.orderCount());
                }
            }
        }

        BigDecimal bestAskPrice = null;
        Integer bestAskQty = null;
        Integer bestAskOrders = null;
        long totalAskQty = 0L;
        int totalAskOrders = 0;
        int popAsks = 0;

        if (askLevels != null && !askLevels.isEmpty()) {
            DepthLevel a1 = askLevels.getFirst();
            if (a1 != null && a1.isPopulated()) {
                bestAskPrice = a1.price();
                bestAskQty = a1.quantity();
                bestAskOrders = a1.orderCount();
            }
            int limit = Math.min(5, askLevels.size());
            for (int i = 0; i < limit; i++) {
                DepthLevel lvl = askLevels.get(i);
                if (lvl != null && lvl.isPopulated()) {
                    popAsks++;
                    totalAskQty += lvl.quantity();
                    totalAskOrders += Math.max(0, lvl.orderCount());
                }
            }
        }

        return new AggregatedDepthSummary(
                bestBidPrice,
                bestBidQty,
                bestBidOrders,
                bestAskPrice,
                bestAskQty,
                bestAskOrders,
                bidLevels != null ? totalBidQty : null,
                askLevels != null ? totalAskQty : null,
                bidLevels != null ? totalBidOrders : null,
                askLevels != null ? totalAskOrders : null,
                popBids,
                popAsks
        );
    }
}