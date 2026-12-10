package com.marketanalytics.quality.completeness;

import com.marketanalytics.optionchain.model.ChainCompleteness;
import com.marketanalytics.quality.model.DataCompletenessReport;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Component
public class OptionChainCompletenessEvaluator {

    public DataCompletenessReport evaluate(String chainId, ChainCompleteness completeness) {
        if (completeness == null) {
            return new DataCompletenessReport(chainId, 0, 0, 0, 0.0, false, Instant.now(), List.of("ChainCompleteness is null"));
        }
        int total = completeness.totalListedStrikes();
        int valid = completeness.strikesWithBothFreshQuotes();
        int missing = total - valid;
        double ratio = completeness.freshPairCoverageRatio();
        boolean meets = completeness.meetsMinimumCoverageThreshold();

        List<String> logs = new ArrayList<>(completeness.completenessFlags());
        return new DataCompletenessReport(
                chainId,
                total,
                valid,
                missing,
                ratio,
                meets,
                Instant.now(),
                logs
        );
    }
}