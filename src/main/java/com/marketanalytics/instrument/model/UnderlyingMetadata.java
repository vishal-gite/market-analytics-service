package com.marketanalytics.instrument.model;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

/**
 * Metadata for spot indices and volatility indices (NIFTY 50, BANKNIFTY, INDIA VIX).
 * Explicitly encodes that index spot ticks do not carry traded volume, OI, or order-book depth.
 */
public record UnderlyingMetadata(
        long instrumentToken,
        InstrumentIdentity identity,
        UUID masterVersionId,
        String tradingSymbol,
        String underlyingSymbol,
        String displayName,
        String exchange,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        InstrumentCategory category,
        boolean hasTradableDerivatives,
        boolean expectsVolumeInTick,
        boolean expectsOpenInterestInTick,
        boolean expectsOrderBookDepthInTick,
        boolean isActive
) implements AnalyticsInstrument {

    public UnderlyingMetadata {
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
        Objects.requireNonNull(identity, "identity cannot be null");
        Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(segment, "segment cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(category, "category cannot be null");

        if (lotSize <= 0) {
            throw new IllegalArgumentException("lotSize must be positive");
        }
        if (tickSize.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("tickSize must be strictly positive");
        }
    }

    public static UnderlyingMetadata createSpotIndex(
            long instrumentToken,
            UUID masterVersionId,
            String tradingSymbol,
            String canonicalUnderlyingSymbol,
            String exchange,
            BigDecimal tickSize
    ) {
        InstrumentIdentity id = InstrumentIdentity.forUnderlying(
                exchange, tradingSymbol, canonicalUnderlyingSymbol, masterVersionId
        );
        return new UnderlyingMetadata(
                instrumentToken,
                id,
                masterVersionId,
                tradingSymbol.trim().toUpperCase(),
                canonicalUnderlyingSymbol.trim().toUpperCase(),
                tradingSymbol.trim(),
                exchange.trim().toUpperCase(),
                "INDICES",
                1,
                tickSize,
                InstrumentCategory.INDEX_UNDERLYING,
                true,
                false, // Index packets never have traded volume
                false, // Index packets never have OI
                false, // Index packets never have 5-level depth
                true
        );
    }

    public static UnderlyingMetadata createVolatilityIndex(
            long instrumentToken,
            UUID masterVersionId,
            String tradingSymbol,
            String canonicalUnderlyingSymbol,
            String exchange,
            BigDecimal tickSize
    ) {
        InstrumentIdentity id = InstrumentIdentity.forUnderlying(
                exchange, tradingSymbol, canonicalUnderlyingSymbol, masterVersionId
        );
        return new UnderlyingMetadata(
                instrumentToken,
                id,
                masterVersionId,
                tradingSymbol.trim().toUpperCase(),
                canonicalUnderlyingSymbol.trim().toUpperCase(),
                tradingSymbol.trim(),
                exchange.trim().toUpperCase(),
                "INDICES",
                1,
                tickSize,
                InstrumentCategory.VOLATILITY_INDEX,
                false,
                false,
                false,
                false,
                true
        );
    }

    @Override
    public ExerciseStyle exerciseStyle() {
        return ExerciseStyle.NONE;
    }

    @Override
    public SettlementType settlementType() {
        return SettlementType.NONE;
    }
}