package com.marketanalytics.volatility.implied;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
import com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource;
import com.marketanalytics.ingestion.shadow.CanonicalObservation.Reason;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/** Published nowhere by default. Builds a descriptive slice at one explicit analytical cut. */
public final class PointInTimeSurface {
    public static final String VERSION = "observed-slices-v1";
    public enum Flag { INSUFFICIENT_COVERAGE, INELIGIBLE_INPUT, CONFLICTING_STRIKE, PRICE_BOUNDS,
                       PARITY, STRIKE_MONOTONICITY, BUTTERFLY, CALENDAR }
    public enum Origin { MARKET_CALIBRATED, INTERPOLATED }
    public record Cut(UUID underlying, Instant marketAt, Instant knownAt, String generation,
                      Instant expiry, PricingModelType model, PremiumSource source) {
        public Cut {
            Objects.requireNonNull(underlying);
            Objects.requireNonNull(marketAt);
            Objects.requireNonNull(knownAt);
            Objects.requireNonNull(generation);
            Objects.requireNonNull(expiry);
            Objects.requireNonNull(model);
            Objects.requireNonNull(source);
        }
    }

    public record Node(UUID contract, UUID observation, boolean call, double strike, double logMoneyness,
                       double years, double iv, double totalVariance, Double delta, double premium,
                       Instant observedAt, Instant availableAt, String formulaVersion) {}
    public record Value(double volatility, double variance, Origin origin) {}
    public record Interval(Value value, List<Flag> flags) {}
    public record Slice(String version, Cut cut, Double forward, Double years, List<Node> observations,
                        List<Node> smile, Value atm, Double riskReversal25, Double butterfly25, List<Flag> flags) {}

    public Slice build(Cut cut, List<AlignedOptionValuation.Result> results, double premiumTolerance) {
        if (results.size() > 4096 || !Double.isFinite(premiumTolerance) || premiumTolerance < 0) {
            throw new IllegalArgumentException("Invalid surface scope or tolerance");
        }
        var flags = EnumSet.noneOf(Flag.class);
        var calls = new TreeMap<Double, Node>();
        var puts = new TreeMap<Double, Node>();
        var prices = new TreeMap<Double, double[]>();
        Double forward = null, years = null, rate = null;
        UUID contextId = null;
        String rateReference = null, yieldReference = null;
        for (var result : results) {
            if (!eligible(cut, result)) {
                flags.add(Flag.INELIGIBLE_INPUT);
                continue;
            }
            var input = result.input();
            double f = input.model() == PricingModelType.BLACK_76 ? input.underlying()
                    : input.underlying() * Math.exp((input.rate() - input.yield()) * input.time());
            double t = input.time();
            if (!Double.isFinite(f) || f <= 0 || t <= 0 || (forward != null
                    && (Double.compare(f, forward) != 0 || Double.compare(t, years) != 0
                        || Double.compare(rate, input.rate()) != 0 || !contextId.equals(result.context().id())
                        || !rateReference.equals(result.terms().rateReference())
                        || !yieldReference.equals(result.terms().yieldReference())))) {
                // A mixed slice is rejected rather than choosing whichever coordinate came first.
                return new Slice(VERSION, cut, null, null, List.of(), List.of(), null, null, null,
                        List.of(Flag.INELIGIBLE_INPUT, Flag.INSUFFICIENT_COVERAGE));
            }
            forward = f;
            years = t;
            rate = input.rate();
            contextId = result.context().id();
            rateReference = result.terms().rateReference();
            yieldReference = result.terms().yieldReference();
            var calibration = result.calibrations().get(cut.source());
            if (calibration == null) {
                flags.add(Flag.INELIGIBLE_INPUT);
                continue;
            }
            double premium = calibration.observedPremium().doubleValue();
            var model = BlackScholesFormula.prepare(input);
            if (premium < model.lower() - premiumTolerance || premium > model.upper() + premiumTolerance) {
                flags.add(Flag.PRICE_BOUNDS);
            }
            var quotePair = prices.computeIfAbsent(input.strike(), ignored -> new double[]{Double.NaN, Double.NaN});
            int side = input.call() ? 0 : 1;
            if (Double.isFinite(quotePair[side]) && quotePair[side] != premium) flags.add(Flag.CONFLICTING_STRIKE);
            quotePair[side] = premium;
            var solved = calibration.inversion();
            var value = calibration.marketCalibratedReprice();
            if (!solved.isSuccess() || value == null || !Double.isFinite(solved.impliedVolatility())) {
                flags.add(Flag.INELIGIBLE_INPUT);
                continue;
            }
            double iv = solved.impliedVolatility();
            var node = new Node(result.option().instrument().canonicalId(), result.option().id(), input.call(),
                    input.strike(), Math.log(input.strike()) - Math.log(f), t, iv, iv * iv * t,
                    value.greeks() == null ? null : value.greeks().delta(), premium, result.option().clocks().marketAt(),
                    later(result.valuationTime(), later(result.terms().knownAt(),
                            later(result.option().clocks().knownAt(), result.context().clocks().knownAt()))),
                    result.formulaVersion());
            if (!Double.isFinite(node.totalVariance())) {
                flags.add(Flag.INELIGIBLE_INPUT);
                continue;
            }
            var book = input.call() ? calls : puts;
            var previous = book.putIfAbsent(input.strike(), node);
            if (previous != null && !previous.equals(node)) flags.add(Flag.CONFLICTING_STRIKE);
        }
        if (forward == null || flags.contains(Flag.CONFLICTING_STRIKE)) {
            flags.add(Flag.INSUFFICIENT_COVERAGE);
            return new Slice(VERSION, cut, forward, years, List.of(), List.of(), null, null, null, List.copyOf(flags));
        }
        diagnostics(prices, forward, Math.exp(-rate * years), premiumTolerance,
                cut.source() == PremiumSource.MID, flags);
        var strikes = new java.util.TreeSet<Double>(calls.keySet());
        strikes.addAll(puts.keySet());
        var smile = new ArrayList<Node>();
        for (double strike : strikes) {
            Node chosen = strike < forward ? puts.get(strike) : calls.get(strike);
            if (chosen == null && strike == forward) chosen = puts.get(strike);
            if (chosen != null) smile.add(chosen);
        }
        Value atm = valueAt(smile, 0, years);
        if (smile.size() < 3 || atm == null) flags.add(Flag.INSUFFICIENT_COVERAGE);
        Double call25 = atDelta(calls.values(), .25), put25 = atDelta(puts.values(), -.25);
        var observed = new ArrayList<>(calls.values());
        observed.addAll(puts.values());
        return new Slice(VERSION, cut, forward, years, List.copyOf(observed), List.copyOf(smile), atm,
                call25 == null || put25 == null ? null : call25 - put25,
                call25 == null || put25 == null || atm == null ? null : (call25 + put25) / 2 - atm.volatility(),
                List.copyOf(flags));
    }

    public Interval between(Slice front, Slice back, double years, double k, double varianceTolerance) {
        Cut a = front.cut(), b = back.cut();
        if (!a.underlying().equals(b.underlying()) || !a.marketAt().equals(b.marketAt())
                || !a.knownAt().equals(b.knownAt()) || !a.generation().equals(b.generation())
                || a.model() != b.model() || a.source() != b.source() || !a.expiry().isBefore(b.expiry())
                || front.years() == null || back.years() == null || !(front.years() < back.years())
                || years < front.years() || years > back.years() || !Double.isFinite(years)
                || !Double.isFinite(k) || !Double.isFinite(varianceTolerance) || varianceTolerance < 0) {
            return new Interval(null, List.of(Flag.INSUFFICIENT_COVERAGE));
        }
        Value left = valueAt(front.smile(), k, front.years()), right = valueAt(back.smile(), k, back.years());
        if (left == null || right == null) return new Interval(null, List.of(Flag.INSUFFICIENT_COVERAGE));
        if (right.variance() + varianceTolerance < left.variance()) return new Interval(null, List.of(Flag.CALENDAR));
        double w = interpolate(front.years(), left.variance(), back.years(), right.variance(), years);
        return new Interval(new Value(Math.sqrt(w / years), w, Origin.INTERPOLATED), List.of());
    }

    private static boolean eligible(Cut cut, AlignedOptionValuation.Result r) {
        return r.inputQuality() == Reason.ACCEPTED && r.input() != null && r.option() != null && r.context() != null
                && r.terms() != null && cut.underlying().equals(r.option().instrument().underlyingId())
                && cut.generation().equals(r.option().quality().referenceGeneration())
                && BlackScholesFormula.VERSION.equals(r.formulaVersion())
                && r.input().model() == cut.model() && cut.marketAt().equals(r.valuationTime())
                && cut.expiry().equals(r.terms().expiry())
                && !r.valuationTime().isAfter(cut.knownAt())
                && !r.terms().knownAt().isAfter(cut.knownAt())
                && !r.option().clocks().knownAt().isAfter(cut.knownAt())
                && !r.context().clocks().knownAt().isAfter(cut.knownAt())
                && !r.option().clocks().marketAt().isAfter(cut.marketAt())
                && !r.context().clocks().marketAt().isAfter(cut.marketAt());
    }

    private static void diagnostics(TreeMap<Double, double[]> quotes, double forward, double discount, double tolerance,
                                    boolean parityApplicable, EnumSet<Flag> flags) {
        for (int side = 0; side < 2; side++) {
            double earlierStrike = 0, earlierPrice = Double.NaN, earlierWidth = 0, earlierChange = Double.NaN;
            for (var entry : quotes.entrySet()) {
                double strike = entry.getKey();
                double[] pair = entry.getValue();
                if (parityApplicable && side == 0 && Double.isFinite(pair[0]) && Double.isFinite(pair[1])
                        && Math.abs(pair[0] - pair[1] - discount * (forward - strike)) > tolerance) {
                    flags.add(Flag.PARITY);
                }
                double price = pair[side];
                if (!Double.isFinite(price)) continue;
                if (Double.isFinite(earlierPrice)) {
                    double change = price - earlierPrice, width = strike - earlierStrike;
                    if ((side == 0 ? change : -change) > tolerance) flags.add(Flag.STRIKE_MONOTONICITY);
                    if (Double.isFinite(earlierChange)
                            && change * earlierWidth - earlierChange * width < -tolerance * (width + earlierWidth)) {
                        flags.add(Flag.BUTTERFLY);
                    }
                    earlierWidth = width;
                    earlierChange = change;
                }
                earlierStrike = strike;
                earlierPrice = price;
            }
        }
    }

    private static Value valueAt(List<Node> smile, double k, double years) {
        Node prior = null;
        for (Node node : smile) {
            if (Math.abs(node.logMoneyness() - k) <= 1e-12) {
                return new Value(node.iv(), node.totalVariance(), Origin.MARKET_CALIBRATED);
            }
            if (node.logMoneyness() > k) {
                if (prior == null) return null;
                double w = interpolate(prior.logMoneyness(), prior.totalVariance(), node.logMoneyness(), node.totalVariance(), k);
                return new Value(Math.sqrt(w / years), w, Origin.INTERPOLATED);
            }
            prior = node;
        }
        return null;
    }

    private static Double atDelta(java.util.Collection<Node> nodes, double target) {
        var sorted = nodes.stream().filter(n -> n.delta() != null).sorted(Comparator.comparingDouble(Node::delta)).toList();
        Node before = null;
        for (Node n : sorted) {
            if (n.delta() == target) return n.iv();
            if (n.delta() > target) return before == null ? null : interpolate(before.delta(), before.iv(), n.delta(), n.iv(), target);
            before = n;
        }
        return null;
    }

    private static Instant later(Instant a, Instant b) { return a.isAfter(b) ? a : b; }
    private static double interpolate(double x, double y, double x2, double y2, double at) {
        return y + (y2 - y) * ((at - x) / (x2 - x));
    }
}
