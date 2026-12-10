package com.marketanalytics.optionchain.pcr;

import com.marketanalytics.optionchain.model.StrikeAnalytics;
import com.marketanalytics.optionchain.model.StrikeAnalytics.MoneynessBucket;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Computes Open-Interest-based Put-Call Ratios (PCR_OI = sum(PutOI) / sum(CallOI))
 * across the full expiry, Near-ATM band, OTM strikes, ITM strikes, and OI change ratios.
 */
@Component
public class OiPcrCalculator {

    public record OiPcrMetrics(
            Double overallOiPcr,
            Double nearAtmOiPcr,
            Double otmOiPcr,
            Double itmOiPcr,
            Double oiChangeRatioRecent,
            Double oiChangeRatio15m,
            Double oiChangeRatio30m
    ) {}

    public OiPcrMetrics calculate(List<StrikeAnalytics> strikes) {
        if (strikes == null || strikes.isEmpty()) {
            return new OiPcrMetrics(null, null, null, null, null, null, null);
        }

        long totalCallOi = 0L;
        long totalPutOi = 0L;

        long nearAtmCallOi = 0L;
        long nearAtmPutOi = 0L;

        long otmCallOi = 0L;
        long otmPutOi = 0L;

        long itmCallOi = 0L;
        long itmPutOi = 0L;

        long posCallDeltaRecent = 0L;
        long posPutDeltaRecent = 0L;
        long posCallDelta15m = 0L;
        long posPutDelta15m = 0L;
        long posCallDelta30m = 0L;
        long posPutDelta30m = 0L;

        for (StrikeAnalytics sa : strikes) {
            var call = sa.callLeg();
            var put = sa.putLeg();

            if (call != null && call.hasValidOi()) {
                long cOi = call.openInterest();
                totalCallOi += cOi;
                if (sa.nearAtmStrike()) {
                    nearAtmCallOi += cOi;
                }
                if (sa.callMoneynessBucket() == MoneynessBucket.OTM) {
                    otmCallOi += cOi;
                } else if (sa.callMoneynessBucket() == MoneynessBucket.ITM) {
                    itmCallOi += cOi;
                }
                if (call.oiChangeRecent() != null && call.oiChangeRecent() > 0L) {
                    posCallDeltaRecent += call.oiChangeRecent();
                }
                if (call.oiChange15m() != null && call.oiChange15m() > 0L) {
                    posCallDelta15m += call.oiChange15m();
                }
                if (call.oiChange30m() != null && call.oiChange30m() > 0L) {
                    posCallDelta30m += call.oiChange30m();
                }
            }

            if (put != null && put.hasValidOi()) {
                long pOi = put.openInterest();
                totalPutOi += pOi;
                if (sa.nearAtmStrike()) {
                    nearAtmPutOi += pOi;
                }
                if (sa.putMoneynessBucket() == MoneynessBucket.OTM) {
                    otmPutOi += pOi;
                } else if (sa.putMoneynessBucket() == MoneynessBucket.ITM) {
                    itmPutOi += pOi;
                }
                if (put.oiChangeRecent() != null && put.oiChangeRecent() > 0L) {
                    posPutDeltaRecent += put.oiChangeRecent();
                }
                if (put.oiChange15m() != null && put.oiChange15m() > 0L) {
                    posPutDelta15m += put.oiChange15m();
                }
                if (put.oiChange30m() != null && put.oiChange30m() > 0L) {
                    posPutDelta30m += put.oiChange30m();
                }
            }
        }

        return new OiPcrMetrics(
                safeRatio(totalPutOi, totalCallOi),
                safeRatio(nearAtmPutOi, nearAtmCallOi),
                safeRatio(otmPutOi, otmCallOi),
                safeRatio(itmPutOi, itmCallOi),
                safeRatio(posPutDeltaRecent, posCallDeltaRecent),
                safeRatio(posPutDelta15m, posCallDelta15m),
                safeRatio(posPutDelta30m, posCallDelta30m)
        );
    }

    public Double computeSingleStrikeOiPcr(Long putOi, Long callOi) {
        if (putOi == null || callOi == null || putOi < 0L || callOi <= 0L) {
            return null;
        }
        return (double) putOi / (double) callOi;
    }

    private Double safeRatio(long numerator, long denominator) {
        if (denominator <= 0L || numerator < 0L) {
            return null;
        }
        return (double) numerator / (double) denominator;
    }
}