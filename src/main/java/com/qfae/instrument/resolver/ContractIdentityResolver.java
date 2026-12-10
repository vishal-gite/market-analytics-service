package com.qfae.instrument.resolver;

import com.qfae.instrument.client.InstrumentMasterSnapshotClient;
import com.qfae.instrument.model.AnalyticsInstrument;
import com.qfae.instrument.model.FuturesContractMetadata;
import com.qfae.instrument.model.InstrumentIdentity;
import com.qfae.instrument.model.OptionContractMetadata;
import com.qfae.instrument.model.UnderlyingMetadata;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

/**
 * Resolves and constructs canonical InstrumentIdentity objects for underlyings, futures, and options.
 */
@Component
public class ContractIdentityResolver {

    public String resolveCanonicalUnderlyingSymbol(String rawSymbol) {
        return InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(rawSymbol);
    }

    public InstrumentIdentity extractIdentity(AnalyticsInstrument instrument) {
        if (instrument == null) {
            throw new IllegalArgumentException("instrument cannot be null");
        }
        return instrument.identity();
    }

    public InstrumentIdentity buildOptionIdentity(
            String exchange,
            String tradingSymbol,
            UUID masterVersionId,
            String underlying,
            LocalDate expiryDate,
            BigDecimal strikePrice,
            OptionContractMetadata.OptionType optionType
    ) {
        String normUnderlying = resolveCanonicalUnderlyingSymbol(underlying);
        return InstrumentIdentity.forOption(
                exchange,
                tradingSymbol,
                masterVersionId,
                normUnderlying,
                expiryDate,
                strikePrice,
                optionType
        );
    }

    public InstrumentIdentity buildFuturesIdentity(
            String exchange,
            String tradingSymbol,
            UUID masterVersionId,
            String underlying,
            LocalDate expiryDate
    ) {
        String normUnderlying = resolveCanonicalUnderlyingSymbol(underlying);
        return InstrumentIdentity.forFutures(
                exchange,
                tradingSymbol,
                masterVersionId,
                normUnderlying,
                expiryDate
        );
    }

    public InstrumentIdentity buildUnderlyingIdentity(
            String exchange,
            String tradingSymbol,
            String underlying,
            UUID masterVersionId
    ) {
        String normUnderlying = resolveCanonicalUnderlyingSymbol(underlying);
        return InstrumentIdentity.forUnderlying(
                exchange,
                tradingSymbol,
                normUnderlying,
                masterVersionId
        );
    }

    public boolean belongsToUnderlying(AnalyticsInstrument instrument, String targetUnderlying) {
        if (instrument == null || targetUnderlying == null) {
            return false;
        }
        String canonicalTarget = resolveCanonicalUnderlyingSymbol(targetUnderlying);
        return switch (instrument) {
            case UnderlyingMetadata und -> und.underlyingSymbol().equalsIgnoreCase(canonicalTarget);
            case OptionContractMetadata opt -> opt.underlyingSymbol().equalsIgnoreCase(canonicalTarget);
            case FuturesContractMetadata fut -> fut.underlyingSymbol().equalsIgnoreCase(canonicalTarget);
        };
    }
}