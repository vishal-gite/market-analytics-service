package com.marketanalytics.quality.completeness;

import com.marketanalytics.quality.model.DataCompletenessReport;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Component
public class HistoricalCoverageEvaluator {

    public DataCompletenessReport evaluateSeriesCoverage(
            String seriesId,
            int expectedBars,
            int actualBarsPresent
    ) {
        int missing = Math.max(0, expectedBars - actualBarsPresent);
        double ratio = expectedBars > 0 ? ((double) actualBarsPresent / (double) expectedBars) : 0.0;
        boolean meets = ratio >= 0.85;

        List<String> logs = missing > 0 ? List.of("MISSING_HISTORICAL_BARS:" + missing) : List.of();
        return new DataCompletenessReport(
                seriesId,
                expectedBars,
                actualBarsPresent,
                missing,
                ratio,
                meets,
                Instant.now(),
                logs
        );
    }
}