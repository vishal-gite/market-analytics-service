package com.marketanalytics.optionchain.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Captures the structural and observational completeness of an expiry's Option Chain.
 * Ensures downstream consumers know whether PCR, OI, and Max Pain were computed on a full or partial chain.
 */
public record ChainCompleteness(
        int totalListedStrikes,
        int totalListedContracts,
        int strikesWithBothContractsListed,
        int strikesWithBothLiveQuotes,
        int strikesWithBothFreshQuotes,
        int strikesWithBothValidOi,
        int missingContractCount,
        int missingOrStaleQuoteCount,
        int missingOiContractCount,
        double livePairCoverageRatio,
        double freshPairCoverageRatio,
        double oiPairCoverageRatio,
        boolean meetsMinimumCoverageThreshold,
        List<BigDecimal> incompleteStrikePrices,
        List<String> completenessFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public ChainCompleteness {
        Objects.requireNonNull(incompleteStrikePrices, "incompleteStrikePrices cannot be null");
        Objects.requireNonNull(completenessFlags, "completenessFlags cannot be null");
        incompleteStrikePrices = List.copyOf(incompleteStrikePrices);
        completenessFlags = List.copyOf(completenessFlags);
    }

    public boolean isFullyComplete() {
        return totalListedStrikes > 0
                && strikesWithBothFreshQuotes == totalListedStrikes
                && strikesWithBothValidOi == totalListedStrikes
                && missingContractCount == 0;
    }
}