package com.marketanalytics.instrument.model;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Sealed hierarchy representing any financial instrument resolved by Service 2.
 */
public sealed interface AnalyticsInstrument
        permits UnderlyingMetadata, OptionContractMetadata, FuturesContractMetadata {

    enum InstrumentCategory {
        INDEX_UNDERLYING,
        VOLATILITY_INDEX,
        EQUITY_UNDERLYING,
        INDEX_OPTION,
        INDEX_FUTURE
    }

    enum ExerciseStyle {
        EUROPEAN,
        AMERICAN,
        NONE
    }

    enum SettlementType {
        CASH_SETTLED,
        PHYSICALLY_SETTLED,
        NONE
    }

    long instrumentToken();

    InstrumentIdentity identity();

    UUID masterVersionId();

    String tradingSymbol();

    String underlyingSymbol();

    String exchange();

    String segment();

    int lotSize();

    BigDecimal tickSize();

    InstrumentCategory category();

    ExerciseStyle exerciseStyle();

    SettlementType settlementType();

    boolean isActive();

    default boolean isOption() {
        return this instanceof OptionContractMetadata;
    }

    default boolean isFuture() {
        return this instanceof FuturesContractMetadata;
    }

    default boolean isUnderlying() {
        return this instanceof UnderlyingMetadata;
    }

    default boolean isVolatilityIndex() {
        return category() == InstrumentCategory.VOLATILITY_INDEX;
    }
}