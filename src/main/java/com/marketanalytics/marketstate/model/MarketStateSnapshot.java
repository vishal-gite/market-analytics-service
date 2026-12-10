package com.marketanalytics.marketstate.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Aggregated point-in-time market state snapshot for an underlying ecosystem
 * (Spot index + India VIX + Futures curve + Option chains by expiry).
 */
public record MarketStateSnapshot(
        String underlyingSymbol,
        Instant snapshotCreatedAt,
        UnderlyingMarketState underlyingState,
        UnderlyingMarketState indiaVixState,
        List<FuturesMarketState> futuresStates,
        Map<LocalDate, List<OptionMarketState>> optionStatesByExpiry
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public MarketStateSnapshot {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(snapshotCreatedAt, "snapshotCreatedAt cannot be null");
        futuresStates = futuresStates != null ? List.copyOf(futuresStates) : List.of();
        optionStatesByExpiry = optionStatesByExpiry != null ? Map.copyOf(optionStatesByExpiry) : Map.of();
    }

    public boolean hasValidSpotState() {
        return underlyingState != null
                && underlyingState.spotPrice() != null
                && underlyingState.spotPrice().compareTo(BigDecimal.ZERO) > 0;
    }

    public Optional<FuturesMarketState> findFuturesForExpiry(LocalDate expiryDate) {
        if (expiryDate == null) {
            return Optional.empty();
        }
        return futuresStates.stream()
                .filter(f -> expiryDate.equals(f.expiryDate()))
                .findFirst();
    }

    public List<OptionMarketState> getOptionsForExpiry(LocalDate expiryDate) {
        if (expiryDate == null) {
            return List.of();
        }
        return optionStatesByExpiry.getOrDefault(expiryDate, List.of());
    }
}