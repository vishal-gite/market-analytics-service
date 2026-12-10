package com.marketanalytics.volatility.implied;

import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
import com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource;
import com.marketanalytics.ingestion.shadow.CanonicalObservation;
import com.marketanalytics.ingestion.shadow.ShardHistory;
import com.marketanalytics.pricing.iv.ImpliedVolatilityResult;
import java.time.Instant;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

public final class PointInTimeIvHistory {
    private PointInTimeIvHistory() {}

    public record Cohort(UUID contract, UUID underlying, Instant expiry, PricingModelType model,
                         PremiumSource premiumSource, String generation, String formulaVersion) {}
    public record Sample(Cohort cohort, UUID sourceIdentity, UUID valuationIdentity, Instant observedAt,
                         Instant valuationAt, Instant knownAt,
                         double strike, double timeToExpiry, ImpliedVolatilityResult inversion) {
        public Sample(Cohort cohort, UUID sourceIdentity, Instant observedAt, Instant knownAt,
                      double strike, double timeToExpiry, ImpliedVolatilityResult inversion) {
            this(cohort, sourceIdentity, sourceIdentity, observedAt, observedAt, knownAt, strike, timeToExpiry, inversion);
        }
        public boolean eligible() {
            return inversion.isSuccess() && Double.isFinite(inversion.impliedVolatility());
        }
    }
    public enum Status { AVAILABLE, INCONSISTENT_HISTORY, INSUFFICIENT_HISTORY }
    public record Comparison(Status status, int samples, Double rank, Double percentile) {}
    public record Horizon(Instant start, Instant end, String convention) {
        public Horizon {
            if (start == null || end == null || !start.isBefore(end) || convention == null || convention.isBlank()) {
                throw new IllegalArgumentException("Invalid comparison horizon");
            }
        }
    }
    public record VarianceSpread(double impliedVariance, double realizedVariance, double impliedLessRealized) {}
    public record ObservedVix(double indexPoints, double annualVolatility, CanonicalObservation provenance) {}
    public record VolatilitySpread(double implied, double realized, double impliedLessRealized, String realizedEstimator) {}

    public static List<Sample> observations(AlignedOptionValuation.Result valuation) {
        if (valuation.inputQuality() != CanonicalObservation.Reason.ACCEPTED || valuation.input() == null) return List.of();
        var option = valuation.option();
        Instant knowledge = valuation.knowledgeCut();
        return valuation.calibrations().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey()).map(entry ->
                new Sample(new Cohort(option.instrument().canonicalId(), option.instrument().underlyingId(),
                        valuation.terms().expiry(), valuation.input().model(), entry.getKey(),
                        valuation.terms().generation(), valuation.formulaVersion()), option.id(),
                        UUID.nameUUIDFromBytes((option.id() + "|" + valuation.context().id() + "|" + valuation.valuationTime()
                                + "|" + knowledge + "|" + valuation.terms() + "|" + valuation.input() + "|"
                                + entry.getKey() + "|" + entry.getValue().inversion() + "|" + valuation.formulaVersion())
                                .getBytes(StandardCharsets.UTF_8)),
                        option.clocks().marketAt(), valuation.valuationTime(), knowledge, valuation.input().strike(),
                        valuation.input().time(), entry.getValue().inversion())).toList();
    }

    public static Comparison compare(Sample current, List<Sample> prior, Instant from, Instant knownCut, int minimum) {
        if (minimum < 2 || prior.size() > 16384 || from == null || knownCut == null) {
            throw new IllegalArgumentException("Invalid IV comparison window");
        }
        if (!current.eligible() || current.knownAt().isAfter(knownCut) || !from.isBefore(current.valuationAt())) {
            return new Comparison(Status.INSUFFICIENT_HISTORY, 0, null, null);
        }
        var bySource = new HashMap<UUID, Sample>();
        var byValuation = new HashMap<UUID, Sample>();
        var samplingOrder = java.util.Comparator.comparing(Sample::valuationAt).thenComparing(Sample::knownAt)
                .thenComparing(Sample::valuationIdentity);
        for (var sample : prior) {
            if (!current.cohort().equals(sample.cohort()) || !sample.eligible()
                    || sample.sourceIdentity().equals(current.sourceIdentity())
                    || sample.valuationAt().isBefore(from) || !sample.valuationAt().isBefore(current.valuationAt())
                    || sample.knownAt().isAfter(knownCut)) continue;
            var before = byValuation.putIfAbsent(sample.valuationIdentity(), sample);
            if (before != null && !before.equals(sample)) {
                return new Comparison(Status.INCONSISTENT_HISTORY, bySource.size(), null, null);
            }
            bySource.merge(sample.sourceIdentity(), sample, (a, b) -> samplingOrder.compare(a, b) <= 0 ? a : b);
        }
        int size = bySource.size();
        if (size < minimum) return new Comparison(Status.INSUFFICIENT_HISTORY, size, null, null);
        int below = 0, equal = 0;
        double min = Double.POSITIVE_INFINITY, max = Double.NEGATIVE_INFINITY;
        double now = current.inversion().impliedVolatility();
        for (Sample sample : bySource.values()) {
            double iv = sample.inversion().impliedVolatility();
            if (iv < now) below++;
            if (iv == now) equal++;
            min = Math.min(min, iv);
            max = Math.max(max, iv);
        }
        return new Comparison(Status.AVAILABLE, size, max == min ? null : (now - min) / (max - min),
                (below + .5 * equal) / size);
    }

    /** Descriptive spread over explicitly matched horizons. Values are unannualized variances. */
    public static VarianceSpread compareVariance(Horizon impliedHorizon, double impliedVariance,
                                                  Horizon realizedHorizon, double realizedVariance) {
        if (!impliedHorizon.equals(realizedHorizon) || !Double.isFinite(impliedVariance)
                || !Double.isFinite(realizedVariance) || impliedVariance < 0 || realizedVariance < 0) return null;
        return new VarianceSpread(impliedVariance, realizedVariance, impliedVariance - realizedVariance);
    }

    public static VolatilitySpread compareVolatility(Horizon impliedHorizon, double implied,
                                                     Horizon realizedHorizon, double realized, String estimator) {
        if (!impliedHorizon.equals(realizedHorizon) || !Double.isFinite(implied) || !Double.isFinite(realized)
                || implied < 0 || realized < 0 || estimator == null || estimator.isBlank()) return null;
        return new VolatilitySpread(implied, realized, implied - realized, estimator);
    }

    public static ObservedVix observedVix(ShardHistory observations, UUID verifiedVixId, String generation,
                                          Instant marketCut, Instant knowledgeCut, Duration maxAge) {
        var selected = observations.select(verifiedVixId, marketCut, knowledgeCut, maxAge);
        var observation = selected.observation();
        if (selected.reason() != CanonicalObservation.Reason.ACCEPTED
                || observation.instrument().product() != CanonicalObservation.Product.SPOT
                || !"INDIA VIX".equalsIgnoreCase(observation.instrument().symbol())
                || !generation.equals(observation.quality().referenceGeneration())
                || !(observation.body() instanceof CanonicalObservation.Quote quote) || quote.lastPrice() == null) {
            return null;
        }
        double points = quote.lastPrice().doubleValue();
        return Double.isFinite(points) && points > 0 ? new ObservedVix(points, points / 100, observation) : null;
    }

}
