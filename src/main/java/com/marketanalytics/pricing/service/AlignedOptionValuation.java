package com.marketanalytics.pricing.service;

import com.marketanalytics.ingestion.shadow.CanonicalObservation;
import com.marketanalytics.ingestion.shadow.ShardHistory;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.pricing.iv.ImpliedVolatilityResult;
import com.marketanalytics.pricing.model.PricingModelType;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;

/** Stateless handoff from a caller-owned shard cut. No publication or scheduling side effects. */
public final class AlignedOptionValuation {
    public enum PremiumSource { BID, ASK, MID, LAST_TRADE }
    public enum ValuationKind { INDEPENDENT_MODEL_VALUATION, ASSUMPTION_BASED_VALUATION }

    public record Terms(UUID contractId, String specVersion, String generation, Instant expiry, Instant knownAt,
                        double rate, double yield, String rateReference, String yieldReference) {}
    public record Policy(Duration maxOptionAge, Duration maxContextAge, Duration maxSkew,
                         Duration maxTradeAge, BigDecimal maximumSpread, boolean allowLocked, boolean allowLastTrade) {
        public Policy {
            for (var duration : new Duration[]{maxOptionAge, maxContextAge, maxSkew, maxTradeAge}) {
                if (duration == null || duration.isNegative()) throw new IllegalArgumentException("Invalid age policy");
            }
            if (maximumSpread == null || maximumSpread.signum() < 0) {
                throw new IllegalArgumentException("Invalid spread policy");
            }
        }
    }
    public enum VolatilityOrigin { OBSERVED, ESTIMATED, ASSUMED }

    public record Volatility(double value, String reference, ValuationKind kind, UUID applicableId,
                             Instant asOf, Instant knownAt, Instant windowStart, String method,
                             String sourceVersion, String datasetRevision, VolatilityOrigin origin) {
        public Volatility {
            if (!Double.isFinite(value) || value < 0 || !named(reference) || kind == null) {
                throw new IllegalArgumentException("Invalid independent volatility");
            }
        }
    }
    public record Calibration(BigDecimal observedPremium, ImpliedVolatilityResult inversion,
                              BlackScholesFormula.Valuation marketCalibratedReprice) {}
    public record Result(Reason inputQuality, String formulaVersion, Instant valuationTime, Instant knowledgeCut,
                         CanonicalObservation option, CanonicalObservation context, Terms terms,
                         BlackScholesFormula.Input input, Map<PremiumSource, Calibration> calibrations,
                         Volatility independentVolatility, BlackScholesFormula.Valuation independentValuation) {
        public Result {
            calibrations = Map.copyOf(calibrations);
        }
    }

    private final BrentImpliedVolatilitySolver solver;

    public AlignedOptionValuation(BrentImpliedVolatilitySolver solver) {
        this.solver = Objects.requireNonNull(solver);
    }

    public BrentImpliedVolatilitySolver.NumericalPolicy numericalPolicy() {
        return solver.numericalPolicy();
    }

    public Result calculate(ShardHistory options, UUID optionId, ShardHistory contexts, UUID contextId,
                            PricingModelType model, Instant valuationTime, Instant knowledgeCut,
                            Terms terms, Policy policy, Volatility independent) {
        if (valuationTime == null || knowledgeCut == null || knowledgeCut.isBefore(valuationTime)) {
            return unavailable(Reason.CLOCK_UNVERIFIED, valuationTime, knowledgeCut, null, null, terms);
        }
        var option = options.select(optionId, valuationTime, knowledgeCut, policy.maxOptionAge());
        var context = contexts.select(contextId, valuationTime, knowledgeCut, policy.maxContextAge());
        var aligned = ShardHistory.alignOption(option, context, policy.maxSkew());
        var a = option.observation();
        var b = context.observation();
        if (aligned.reason() != Reason.ACCEPTED) {
            return unavailable(aligned.reason(), valuationTime, knowledgeCut, a, b, terms);
        }
        if (!validTerms(terms, a, knowledgeCut)) {
            return unavailable(Reason.MISSING_REFERENCE, valuationTime, knowledgeCut, a, b, terms);
        }
        if (independent != null && !trustedVolatility(independent, a, valuationTime, knowledgeCut)) {
            return unavailable(Reason.MISSING_REFERENCE, valuationTime, knowledgeCut, a, b, terms);
        }
        if (!valuationTime.isBefore(terms.expiry())) {
            return unavailable(Reason.EXPIRED, valuationTime, knowledgeCut, a, b, terms);
        }
        if (model == null || b.instrument().product() != (model == PricingModelType.BLACK_76 ? Product.FUTURE : Product.SPOT)
                || !(a.body() instanceof Quote quote) || !(b.body() instanceof Quote coordinate)
                || !positive(coordinate.lastPrice())) {
            return unavailable(Reason.INVALID_MARKET_VALUE, valuationTime, knowledgeCut, a, b, terms);
        }
        if (model == PricingModelType.BLACK_76) {
            if (b.quality().effectiveExpiry() == null) {
                return unavailable(Reason.MISSING_REFERENCE, valuationTime, knowledgeCut, a, b, terms);
            }
            if (!terms.expiry().equals(b.quality().effectiveExpiry())) {
                return unavailable(Reason.IDENTITY_CONFLICT, valuationTime, knowledgeCut, a, b, terms);
            }
            Instant traded = b.clocks().lastTradeAt();
            if (traded == null || traded.isAfter(b.clocks().marketAt())) {
                return unavailable(Reason.CLOCK_UNVERIFIED, valuationTime, knowledgeCut, a, b, terms);
            }
            if (Duration.between(traded, valuationTime).compareTo(policy.maxContextAge()) > 0) {
                return unavailable(Reason.STALE_INPUT, valuationTime, knowledgeCut, a, b, terms);
            }
        }

        BlackScholesFormula.Input input;
        BlackScholesFormula.Prepared prepared;
        BlackScholesFormula.Valuation independentValue;
        try {
            Duration remaining = Duration.between(valuationTime, terms.expiry());
            double years = (remaining.getSeconds() + remaining.getNano() * 1e-9) / (365 * 86_400.0);
            input = new BlackScholesFormula.Input(model, a.instrument().side() == Side.CE,
                    coordinate.lastPrice().doubleValue(), a.instrument().strike().doubleValue(),
                    years, terms.rate(), terms.yield());
            prepared = BlackScholesFormula.prepare(input);
            independentValue = independent == null ? null : prepared.evaluate(independent.value());
        } catch (IllegalArgumentException | ArithmeticException failure) {
            return unavailable(Reason.INVALID_MARKET_VALUE, valuationTime, knowledgeCut, a, b, terms);
        }
        var calibrations = new EnumMap<PremiumSource, Calibration>(PremiumSource.class);
        var byPrice = new HashMap<BigDecimal, Calibration>();
        premiums(a, quote, valuationTime, policy).forEach((source, price) -> calibrations.put(source,
                byPrice.computeIfAbsent(price.stripTrailingZeros(), ignored -> {
                    var tick = a.instrument().tickSize();
                    var solved = solver.solveMarket(input, price.doubleValue(), tick == null ? null : tick.doubleValue());
                    return new Calibration(price, solved, solved.isSuccess()
                            ? prepared.evaluate(solved.impliedVolatility()) : null);
                })));
        return new Result(Reason.ACCEPTED, BlackScholesFormula.VERSION, valuationTime, knowledgeCut, a, b, terms,
                input, calibrations, independent, independentValue);
    }

    private static Map<PremiumSource, BigDecimal> premiums(CanonicalObservation observation, Quote quote,
                                                           Instant cut, Policy policy) {
        var result = new EnumMap<PremiumSource, BigDecimal>(PremiumSource.class);
        var depth = quote.marketDepth();
        if (depth != null) {
            BigDecimal bid = best(depth.bids(), true);
            BigDecimal ask = best(depth.asks(), false);
            if (bid == null || ask == null) {
                if (bid != null) result.put(PremiumSource.BID, bid);
                if (ask != null) result.put(PremiumSource.ASK, ask);
            } else if ((bid.compareTo(ask) < 0 || policy.allowLocked() && bid.compareTo(ask) == 0)
                    && ask.subtract(bid).compareTo(policy.maximumSpread()) <= 0) {
                result.put(PremiumSource.BID, bid);
                result.put(PremiumSource.ASK, ask);
                result.put(PremiumSource.MID, bid.add(ask).divide(BigDecimal.valueOf(2)));
            }
        }
        Instant trade = observation.clocks().lastTradeAt();
        BigDecimal bid = result.get(PremiumSource.BID), ask = result.get(PremiumSource.ASK);
        if (policy.allowLastTrade() && trade != null && !trade.isAfter(observation.clocks().marketAt())
                && !trade.isAfter(cut) && Duration.between(trade, cut).compareTo(policy.maxTradeAge()) <= 0
                && positive(quote.lastPrice()) && bid != null && ask != null
                && quote.lastPrice().compareTo(bid) >= 0 && quote.lastPrice().compareTo(ask) <= 0) {
            result.put(PremiumSource.LAST_TRADE, quote.lastPrice());
        }
        return result;
    }

    private static BigDecimal best(java.util.List<Level> levels, boolean bid) {
        BigDecimal selected = null;
        for (var level : levels) {
            if (level.quantity() > 0 && positive(level.price())
                    && (selected == null || (bid ? level.price().compareTo(selected) > 0 : level.price().compareTo(selected) < 0))) {
                selected = level.price();
            }
        }
        return selected;
    }

    private static boolean validTerms(Terms terms, CanonicalObservation option, Instant knowledgeCut) {
        return terms != null && option.instrument().canonicalId().equals(terms.contractId())
                && option.instrument().specVersion().equals(terms.specVersion())
                && option.quality().referenceGeneration().equals(terms.generation())
                && terms.expiry() != null && terms.expiry().equals(option.quality().effectiveExpiry())
                && terms.knownAt() != null && !terms.knownAt().isAfter(knowledgeCut)
                && option.instrument().expiry().equals(terms.expiry().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate())
                && named(terms.rateReference()) && named(terms.yieldReference())
                && Double.isFinite(terms.rate()) && Double.isFinite(terms.yield());
    }

    private static boolean trustedVolatility(Volatility vol, CanonicalObservation option, Instant cut, Instant knownCut) {
        return (option.instrument().canonicalId().equals(vol.applicableId())
                || option.instrument().underlyingId().equals(vol.applicableId()))
                && vol.asOf() != null && vol.knownAt() != null && !vol.asOf().isAfter(cut)
                && !vol.knownAt().isAfter(knownCut) && !vol.knownAt().isBefore(vol.asOf())
                && (vol.windowStart() == null || !vol.windowStart().isAfter(vol.asOf()))
                && vol.origin() != null && named(vol.method()) && named(vol.sourceVersion())
                && (vol.origin() != VolatilityOrigin.ESTIMATED
                    || vol.windowStart() != null && named(vol.datasetRevision()))
                && (vol.kind() == ValuationKind.ASSUMPTION_BASED_VALUATION) == (vol.origin() == VolatilityOrigin.ASSUMED);
    }

    private static boolean named(String value) { return value != null && !value.isBlank(); }
    private static boolean positive(BigDecimal value) { return value != null && value.signum() > 0; }

    private static Result unavailable(Reason reason, Instant time, Instant knowledgeCut, CanonicalObservation option,
                                      CanonicalObservation context, Terms terms) {
        return new Result(reason, BlackScholesFormula.VERSION, time, knowledgeCut, option, context, terms,
                null, Map.of(), null, null);
    }
}
