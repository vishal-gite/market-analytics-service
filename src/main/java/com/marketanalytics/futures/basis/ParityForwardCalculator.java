package com.marketanalytics.futures.basis;

import com.marketanalytics.ingestion.shadow.CanonicalObservation.Reason;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
import com.marketanalytics.pricing.service.AlignedOptionValuation.Calibration;
import com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/** Matched European premium parity. The result is implied by quotes, independently of IV. */
public final class ParityForwardCalculator {
    private ParityForwardCalculator() {}

    public record Band(double lower, double upper, double midpoint, Instant expiry, Instant valuation, Instant knowledgeCut,
                       UUID underlying, UUID callSource, UUID putSource, String referenceGeneration) {}

    public static Band calculate(AlignedOptionValuation.Result call, AlignedOptionValuation.Result put,
                                 Instant knowledgeCut, Duration maxOptionSkew) {
        if (!eligible(call, knowledgeCut) || !eligible(put, knowledgeCut)
                || maxOptionSkew == null || maxOptionSkew.isNegative()) return null;
        var c = call.input();
        var p = put.input();
        var cOption = call.option();
        var pOption = put.option();
        if (!c.call() || p.call() || c.model() != p.model() || !cOption.instrument().underlyingId().equals(pOption.instrument().underlyingId())
                || !cOption.instrument().exchange().equals(pOption.instrument().exchange())
                || !cOption.instrument().segment().equals(pOption.instrument().segment())
                || !call.valuationTime().equals(put.valuationTime()) || !call.terms().expiry().equals(put.terms().expiry())
                || !call.knowledgeCut().equals(put.knowledgeCut())
                || !call.terms().generation().equals(put.terms().generation())
                || !call.terms().rateReference().equals(put.terms().rateReference())
                || !call.formulaVersion().equals(put.formulaVersion()) || !call.context().id().equals(put.context().id())
                || c.rate() != p.rate() || c.strike() != p.strike() || c.time() != p.time()
                || Duration.between(cOption.clocks().marketAt(), pOption.clocks().marketAt()).abs().compareTo(maxOptionSkew) > 0) {
            return null;
        }
        BigDecimal cb = premium(call, PremiumSource.BID), ca = premium(call, PremiumSource.ASK);
        BigDecimal pb = premium(put, PremiumSource.BID), pa = premium(put, PremiumSource.ASK);
        if (cb == null || ca == null || pb == null || pa == null
                || cb.signum() <= 0 || pb.signum() <= 0 || cb.compareTo(ca) > 0 || pb.compareTo(pa) > 0) return null;
        double growth = Math.exp(c.rate() * c.time());
        double lower = Math.fma(cb.subtract(pa).doubleValue(), growth, c.strike());
        double upper = Math.fma(ca.subtract(pb).doubleValue(), growth, c.strike());
        if (!Double.isFinite(lower) || !Double.isFinite(upper) || lower <= 0 || upper < lower) return null;
        return new Band(lower, upper, lower + .5 * (upper - lower), call.terms().expiry(), call.valuationTime(), call.knowledgeCut(),
                cOption.instrument().underlyingId(), cOption.id(), pOption.id(), call.terms().generation());
    }

    private static boolean eligible(AlignedOptionValuation.Result result, Instant known) {
        return result != null && known != null && result.inputQuality() == Reason.ACCEPTED && result.input() != null
                && !result.knowledgeCut().isAfter(known) && !result.terms().knownAt().isAfter(known)
                && !result.option().clocks().knownAt().isAfter(known) && !result.context().clocks().knownAt().isAfter(known);
    }

    private static BigDecimal premium(AlignedOptionValuation.Result result, PremiumSource source) {
        Calibration candidate = result.calibrations().get(source);
        return candidate == null ? null : candidate.observedPremium();
    }
}
