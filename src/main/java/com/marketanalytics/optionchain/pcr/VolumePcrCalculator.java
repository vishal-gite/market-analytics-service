package com.marketanalytics.optionchain.pcr;

import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Computes Volume-based Put-Call Ratios (PCR_Volume = sum(PutVolume) / sum(CallVolume))
 * using consistent session-cumulative baselines and rolling interval volume deltas.
 */
@Component
public class VolumePcrCalculator {

    public record VolumePcrMetrics(
            Double overallVolumePcr,
            Double nearAtmVolumePcr,
            Double otmVolumePcr,
            Double itmVolumePcr,
            Double rollingIntervalVolumePcr
    ) {}

    public VolumePcrMetrics calculate(List<StrikeAnalytics> strikes) {
        if (strikes == null || strikes.isEmpty()) {
            return new VolumePcrMetrics(null, null, null, null, null);
        }

        long totalCallVol = 0L;
        long totalPutVol = 0L;

        long nearAtmCallVol = 0L;
        long nearAtmPutVol = 0L;

        long otmCallVol = 0L;
        long otmPutVol = 0L;

        long itmCallVol = 0L;
        long itmPutVol = 0L;

        long intervalCallVol = 0L;
        long intervalPutVol = 0L;

        for (StrikeAnalytics sa : strikes) {
            var call = sa.callLeg();
            var put = sa.putLeg();

            if (call != null && call.hasValidVolume()) {
                long cVol = call.cumulativeVolume();
                totalCallVol += cVol;
                if (sa.nearAtmStrike()) {
                    nearAtmCallVol += cVol;
                }
                if (sa.callMoneynessBucket() == MoneynessBucket.OTM) {
                    otmCallVol += cVol;
                } else if (sa.callMoneynessBucket() == MoneynessBucket.ITM) {
                    itmCallVol += cVol;
                }
                if (call.intervalVolumeDelta() != null && call.intervalVolumeDelta() > 0L) {
                    intervalCallVol += call.intervalVolumeDelta();
                }
            }

            if (put != null && put.hasValidVolume()) {
                long pVol = put.cumulativeVolume();
                totalPutVol += pVol;
                if (sa.nearAtmStrike()) {
                    nearAtmPutVol += pVol;
                }
                if (sa.putMoneynessBucket() == MoneynessBucket.OTM) {
                    otmPutVol += pVol;
                } else if (sa.putMoneynessBucket() == MoneynessBucket.ITM) {
                    itmPutVol += pVol;
                }
                if (put.intervalVolumeDelta() != null && put.intervalVolumeDelta() > 0L) {
                    intervalPutVol += put.intervalVolumeDelta();
                }
            }
        }

        return new VolumePcrMetrics(
                safeRatio(totalPutVol, totalCallVol),
                safeRatio(nearAtmPutVol, nearAtmCallVol),
                safeRatio(otmPutVol, otmCallVol),
                safeRatio(itmPutVol, itmCallVol),
                safeRatio(intervalPutVol, intervalCallVol)
        );
    }

    public Double computeSingleStrikeVolumePcr(Long putVolume, Long callVolume) {
        if (putVolume == null || callVolume == null || putVolume < 0L || callVolume <= 0L) {
            return null;
        }
        return (double) putVolume / (double) callVolume;
    }

    private Double safeRatio(long numerator, long denominator) {
        if (denominator <= 0L || numerator < 0L) {
            return null;
        }
        return (double) numerator / (double) denominator;
    }
}