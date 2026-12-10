package com.marketanalytics.instrument.model;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable versioned business and derivative identity for any market instrument.
 * Prevents numeric instrumentToken reuse from corrupting historical or live analytics.
 */
public record InstrumentIdentity(
        String exchange,
        String tradingSymbol,
        UUID masterVersionId,
        String underlying,
        LocalDate expiryDate,
        BigDecimal normalizedStrike,
        OptionContractMetadata.OptionType optionType,
        String canonicalBusinessKey,
        String canonicalDerivativeKey
) {
    public InstrumentIdentity {
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");

        exchange = exchange.trim().toUpperCase();
        tradingSymbol = tradingSymbol.trim().toUpperCase();
        underlying = underlying != null ? underlying.trim().toUpperCase() : null;
        normalizedStrike = normalizedStrike != null ? normalizedStrike.stripTrailingZeros() : null;

        if (canonicalBusinessKey == null || canonicalBusinessKey.isBlank()) {
            canonicalBusinessKey = exchange + ":" + tradingSymbol + ":" + masterVersionId;
        }
        if (canonicalDerivativeKey == null || canonicalDerivativeKey.isBlank()) {
            canonicalDerivativeKey = buildDerivativeKey(underlying, expiryDate, normalizedStrike, optionType, exchange, tradingSymbol);
        }
    }

    public static InstrumentIdentity forUnderlying(
            String exchange,
            String tradingSymbol,
            String underlyingSymbol,
            UUID masterVersionId
    ) {
        String cleanExchange = Objects.requireNonNull(exchange, "exchange cannot be null").trim().toUpperCase();
        String cleanSymbol = Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null").trim().toUpperCase();
        String cleanUnderlying = Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null").trim().toUpperCase();
        UUID version = Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");

        String businessKey = cleanExchange + ":" + cleanSymbol + ":" + version;
        String derivativeKey = cleanExchange + ":UNDERLYING:" + cleanUnderlying;

        return new InstrumentIdentity(
                cleanExchange,
                cleanSymbol,
                version,
                cleanUnderlying,
                null,
                null,
                null,
                businessKey,
                derivativeKey
        );
    }

    public static InstrumentIdentity forFutures(
            String exchange,
            String tradingSymbol,
            UUID masterVersionId,
            String underlying,
            LocalDate expiryDate
    ) {
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null for futures");
        String cleanExchange = Objects.requireNonNull(exchange, "exchange cannot be null").trim().toUpperCase();
        String cleanSymbol = Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null").trim().toUpperCase();
        String cleanUnderlying = Objects.requireNonNull(underlying, "underlying cannot be null").trim().toUpperCase();
        UUID version = Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");

        String businessKey = cleanExchange + ":" + cleanSymbol + ":" + version;
        String derivativeKey = cleanUnderlying + "|" + expiryDate + "|FUT|" + cleanExchange;

        return new InstrumentIdentity(
                cleanExchange,
                cleanSymbol,
                version,
                cleanUnderlying,
                expiryDate,
                null,
                null,
                businessKey,
                derivativeKey
        );
    }

    public static InstrumentIdentity forOption(
            String exchange,
            String tradingSymbol,
            UUID masterVersionId,
            String underlying,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionContractMetadata.OptionType optionType
    ) {
        Objects.requireNonNull(expiryDate, "expiryDate cannot be null for option");
        Objects.requireNonNull(strikePrice, "strikePrice cannot be null for option");
        Objects.requireNonNull(optionType, "optionType cannot be null for option");

        String cleanExchange = Objects.requireNonNull(exchange, "exchange cannot be null").trim().toUpperCase();
        String cleanSymbol = Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null").trim().toUpperCase();
        String cleanUnderlying = Objects.requireNonNull(underlying, "underlying cannot be null").trim().toUpperCase();
        UUID version = Objects.requireNonNull(masterVersionId, "masterVersionId cannot be null");
        BigDecimal normStrike = strikePrice.stripTrailingZeros();

        String businessKey = cleanExchange + ":" + cleanSymbol + ":" + version;
        String derivativeKey = cleanUnderlying + "|" + expiryDate + "|" + normStrike.toPlainString() + "|" + optionType.name() + "|" + cleanExchange;

        return new InstrumentIdentity(
                cleanExchange,
                cleanSymbol,
                version,
                cleanUnderlying,
                expiryDate,
                normStrike,
                optionType,
                businessKey,
                derivativeKey
        );
    }

    private static String buildDerivativeKey(
            String underlying,
            LocalDate expiryDate,
            BigDecimal normalizedStrike,
            OptionContractMetadata.OptionType optionType,
            String exchange,
            String tradingSymbol
    ) {
        if (underlying != null && expiryDate != null && normalizedStrike != null && optionType != null) {
            return underlying + "|" + expiryDate + "|" + normalizedStrike.toPlainString() + "|" + optionType.name() + "|" + exchange;
        }
        if (underlying != null && expiryDate != null) {
            return underlying + "|" + expiryDate + "|FUT|" + exchange;
        }
        if (underlying != null) {
            return exchange + ":UNDERLYING:" + underlying;
        }
        return exchange + ":SYMBOL:" + tradingSymbol;
    }

    /**
     * Checks if another identity refers to the exact same financial contract across master versions.
     */
    public boolean isSameContractAcrossVersions(InstrumentIdentity other) {
        if (other == null) {
            return false;
        }
        return Objects.equals(this.canonicalDerivativeKey, other.canonicalDerivativeKey);
    }
}