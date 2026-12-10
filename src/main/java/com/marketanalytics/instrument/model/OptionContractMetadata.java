package com.marketanalytics.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * Complete metadata for an exchange-listed index option contract (CE or PE).
 */
public record OptionContractMetadata(
        long instrumentToken,
        InstrumentIdentity identity,
        UUID masterVersionId,
        String tradingSymbol,
        String underlyingSymbol,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        OptionType optionType,
        String exchange,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        ExerciseStyle exerciseStyle,
        SettlementType settlementType,
        boolean isActive
) implements AnalyticsInstrument {

    public enum OptionType {
        CE,
        PE;

        public static OptionType fromString(String value) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("OptionType string cannot be null or blank");
            }
            return switch (value.trim().toUpperCase()) {
                case "CE", "CALL" -> CE;
                case "PE", "PUT" -> PE;
                default -> throw new IllegalArgumentException("Unsupported option type: " + value);
            };
        }

        public OptionType opposite() {
            return this == CE ? PE : CE;
        }
    }

    public OptionContractMetadata {
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
        Objects.requireNonNull(identity, "identity cannot be null");
        Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null");
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null");
        Objects.requireNonNull(optionType, "optionType cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(segment, "segment cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(exerciseStyle, "exerciseStyle cannot be null");
        Objects.requireNonNull(settlementType, "settlementType cannot be null");

        if (strikePrice.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("strikePrice must be strictly positive: " + strikePrice);
        }
        if (lotSize <= 0) {
            throw new IllegalArgumentException("lotSize must be strictly positive: " + lotSize);
        }
        if (tickSize.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("tickSize must be strictly positive: " + tickSize);
        }
        strikePrice = strikePrice.stripTrailingZeros();
    }

    public static OptionContractMetadata createIndexOption(
            long instrumentToken,
            UUID masterVersionId,
            String tradingSymbol,
            String underlyingSymbol,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionType optionType,
            String exchange,
            String segment,
            int lotSize,
            BigDecimal tickSize,
            boolean isActive
    ) {
        String cleanExchange = exchange.trim().toUpperCase();
        String cleanSymbol = tradingSymbol.trim().toUpperCase();
        String cleanUnderlying = underlyingSymbol.trim().toUpperCase();
        String cleanSegment = (segment == null || segment.isBlank()) ? cleanExchange + "-OPT" : segment.trim().toUpperCase();

        InstrumentIdentity id = InstrumentIdentity.forOption(
                cleanExchange,
                cleanSymbol,
                masterVersionId,
                cleanUnderlying,
                expiryDate,
                strikePrice,
                optionType
        );

        return new OptionContractMetadata(
                instrumentToken,
                id,
                masterVersionId,
                cleanSymbol,
                cleanUnderlying,
                expiryDate,
                strikePrice,
                optionType,
                cleanExchange,
                cleanSegment,
                lotSize,
                tickSize,
                ExerciseStyle.EUROPEAN,
                SettlementType.CASH_SETTLED,
                isActive
        );
    }

    @Override
    public InstrumentCategory category() {
        return InstrumentCategory.INDEX_OPTION;
    }

    public boolean isCall() {
        return optionType == OptionType.CE;
    }

    public boolean isPut() {
        return optionType == OptionType.PE;
    }
}