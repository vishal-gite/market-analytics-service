package com.marketanalytics.futures.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

public record FuturesQuality(
        boolean quoteFresh,
        boolean spotAligned,
        boolean validOpenInterest,
        Instant exchangeTimestamp,
        List<String> qualityFlags
) implements Serializable {
    private static final long serialVersionUID = 1L;

    public FuturesQuality {
        Objects.requireNonNull(exchangeTimestamp, "exchangeTimestamp cannot be null");
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }
}