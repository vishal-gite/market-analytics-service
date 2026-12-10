package com.marketanalytics.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * Complete metadata for an exchange-listed index futures contract.
 */
public record FuturesContractMetadata(
        long instrumentToken,
        InstrumentIdentity identity,
        UUID masterVersionId,
        String tradingSymbol,
        String underlyingSymbol,
        LocalDate expiryDate,
        String exchange,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        SettlementType settlementType,
        boolean isActive
) implements AnalyticsInstrument {

    public FuturesContractMetadata {
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
        Objects.requireNonNull(identity, "identity cannot be null");
        Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(segment, "segment cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(settlementType, "settlementType cannot be null");

        if (lotSize <= 0) {
            throw new IllegalArgumentException("lotSize must be strictly positive: " + lotSize);
        }
        if (tickSize.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("tickSize must be strictly positive: " + tickSize);
        }
    }

    public static FuturesContractMetadata createIndexFuture(
            long instrumentToken,
            UUID masterVersionId,
            String tradingSymbol,
            String underlyingSymbol,
            LocalDate expiryDate,
            String exchange,
            String segment,
            int lotSize,
            BigDecimal tickSize,
            boolean isActive
    ) {
        String cleanExchange = exchange.trim().toUpperCase();
        String cleanSymbol = tradingSymbol.trim().toUpperCase();
        String cleanUnderlying = underlyingSymbol.trim().toUpperCase();
        String cleanSegment = (segment == null || segment.isBlank()) ? cleanExchange + "-FUT" : segment.trim().toUpperCase();

        InstrumentIdentity id = InstrumentIdentity.forFutures(
                cleanExchange,
                cleanSymbol,
                masterVersionId,
                cleanUnderlying,
                expiryDate
        );

        return new FuturesContractMetadata(
                instrumentToken,
                id,
                masterVersionId,
                cleanSymbol,
                cleanUnderlying,
                expiryDate,
                cleanExchange,
                cleanSegment,
                lotSize,
                tickSize,
                SettlementType.CASH_SETTLED,
                isActive
        );
    }

    @Override
    public InstrumentCategory category() {
        return InstrumentCategory.INDEX_FUTURE;
    }

    @Override
    public ExerciseStyle exerciseStyle() {
        return ExerciseStyle.NONE;
    }
}