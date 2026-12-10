package com.marketanalytics.optionchain.pcr;

import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.pcr.OiPcrCalculator.OiPcrMetrics;
import com.marketanalytics.optionchain.pcr.VolumePcrCalculator.VolumePcrMetrics;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Unified PCR engine combining OI-based PCRs, Volume-based PCRs, Moneyness-band PCRs (Near-ATM, OTM, ITM),
 * Rolling Volume PCR, and OI Change Ratios.
 */
@Component
public class PcrCalculator {

    public record PcrSuiteResult(
            OiPcrMetrics oiPcr,
            VolumePcrMetrics volumePcr
    ) {}

    private final OiPcrCalculator oiPcrCalculator;
    private final VolumePcrCalculator volumePcrCalculator;

    public PcrCalculator(
            OiPcrCalculator oiPcrCalculator,
            VolumePcrCalculator volumePcrCalculator
    ) {
        this.oiPcrCalculator = oiPcrCalculator;
        this.volumePcrCalculator = volumePcrCalculator;
    }

    public PcrSuiteResult calculateAll(List<StrikeAnalytics> strikes) {
        OiPcrMetrics oiMetrics = oiPcrCalculator.calculate(strikes);
        VolumePcrMetrics volMetrics = volumePcrCalculator.calculate(strikes);
        return new PcrSuiteResult(oiMetrics, volMetrics);
    }

    public Double computeStrikeOiPcr(Long putOi, Long callOi) {
        return oiPcrCalculator.computeSingleStrikeOiPcr(putOi, callOi);
    }

    public Double computeStrikeVolumePcr(Long putVolume, Long callVolume) {
        return volumePcrCalculator.computeSingleStrikeVolumePcr(putVolume, callVolume);
    }
}