package com.marketanalytics.liquidity.model;

import com.marketanalytics.instrument.model.AnalyticsInstrument.InstrumentCategory;
import com.marketanalytics.instrument.model.InstrumentIdentity;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Top-level immutable Liquidity Analytics Snapshot for an instrument.
 * Combines SpreadMetrics, DepthMetrics, LiquidityQuality, and 5-timestamp provenance.
 */
public record LiquiditySnapshot(
        UUID snapshotId,
        long instrumentToken,
        InstrumentIdentity instrumentIdentity,
        String tradingSymbol,
        String underlyingSymbol,
        InstrumentCategory instrumentCategory,
        SpreadMetrics spreadMetrics,
        DepthMetrics depthMetrics,
        LiquidityQuality quality,
        List<UUID> sourceEventIds,
        Instant marketAsOfTimestamp,
        Instant sourceEventTimestamp,
        Instant sourceReceivedTimestamp,
        Instant calculatedAt,
        Instant publishedAt
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public LiquiditySnapshot {
        Objects.requireNonNull(snapshotId, "snapshotId cannot be null");
        Objects.requireNonNull(instrumentIdentity, "instrumentIdentity cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(instrumentCategory, "instrumentCategory cannot be null");
        Objects.requireNonNull(spreadMetrics, "spreadMetrics cannot be null");
        Objects.requireNonNull(depthMetrics, "depthMetrics cannot be null");
        Objects.requireNonNull(quality, "quality cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(sourceEventTimestamp, "sourceEventTimestamp cannot be null");
        Objects.requireNonNull(sourceReceivedTimestamp, "sourceReceivedTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        sourceEventIds = sourceEventIds != null ? List.copyOf(sourceEventIds) : List.of();
    }

    public LiquiditySnapshot withPublishedAt(Instant publicationTime) {
        return new LiquiditySnapshot(
                this.snapshotId,
                this.instrumentToken,
                this.instrumentIdentity,
                this.tradingSymbol,
                this.underlyingSymbol,
                this.instrumentCategory,
                this.spreadMetrics,
                this.depthMetrics,
                this.quality,
                this.sourceEventIds,
                this.marketAsOfTimestamp,
                this.sourceEventTimestamp,
                this.sourceReceivedTimestamp,
                this.calculatedAt,
                publicationTime
        );
    }

    public boolean isValidLiquidity() {
        return quality.status() == LiquidityQuality.LiquidityQualityStatus.VALID
                || quality.status() == LiquidityQuality.LiquidityQualityStatus.PARTIAL_RETAINED_DEPTH;
    }
}