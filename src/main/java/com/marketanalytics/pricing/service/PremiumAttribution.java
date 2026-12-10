package com.marketanalytics.pricing.service;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.Reason.ACCEPTED;
import static com.marketanalytics.pricing.model.PricingModelType.BLACK_SCHOLES_MERTON;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula.Input;
import com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource;
import com.marketanalytics.pricing.service.AlignedOptionValuation.Result;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Per-unit M15/M16 decomposition at the initial model coordinate. */
public final class PremiumAttribution {
    private PremiumAttribution() {}

    public record State(Result valuation, PremiumSource premiumSource) {
        public State {
            if (valuation.inputQuality() != ACCEPTED || valuation.input() == null) {
                throw new IllegalArgumentException("Ineligible valuation");
            }
            if (premiumSource == null && valuation.independentValuation() == null
                    || premiumSource != null && (valuation.calibrations().get(premiumSource) == null
                    || valuation.calibrations().get(premiumSource).marketCalibratedReprice() == null)) {
                throw new IllegalArgumentException("Valuation basis unavailable");
            }
        }

        private double volatility() {
            return premiumSource == null ? valuation.independentVolatility().value()
                    : valuation.calibrations().get(premiumSource).inversion().impliedVolatility();
        }
    }

    public record Components(double delta, double gamma, double vega, double theta, double rho, double yield,
                             double vanna, double volga, double charm, double firstOrder, double selectedSecondOrder) {}
    public record Change(double exactModelChange, Components components, Double approximationResidual) {}
    public record Attribution(UUID contract, Instant start, Instant end, Instant startKnowledgeCut,
                              Instant endKnowledgeCut, UUID startQuote, UUID endQuote, UUID startContext,
                              UUID endContext, Change model, Double observedChange, Double marketResidual,
                              boolean bothEndpointsMarketCalibrated) {}
    public record Shock(double coordinateChange, double volatilityChange, double elapsedYears,
                        double rateChange, double yieldChange) {}
    public record Scenario(Shock shock, BlackScholesFormula.Valuation value, Change change) {}

    public static Attribution compare(State before, State after) {
        var a = before.valuation();
        var b = after.valuation();
        var origin = a.option().instrument();
        var target = b.option().instrument();
        if (!origin.canonicalId().equals(target.canonicalId()) || !origin.underlyingId().equals(target.underlyingId())
                || !a.terms().expiry().equals(b.terms().expiry()) || !a.terms().specVersion().equals(b.terms().specVersion())
                || !a.terms().generation().equals(b.terms().generation())
                || !a.formulaVersion().equals(b.formulaVersion())
                || !a.valuationTime().isBefore(b.valuationTime()) || a.knowledgeCut().isAfter(b.knowledgeCut())
                || before.premiumSource() != after.premiumSource()
                || before.premiumSource() == null && a.independentVolatility().kind() != b.independentVolatility().kind()) {
            throw new IllegalArgumentException("Incompatible attribution endpoints");
        }
        var first = a.input();
        var last = b.input();
        if (first.model() != last.model() || first.call() != last.call() || first.strike() != last.strike()) {
            throw new IllegalArgumentException("Incompatible pricing coordinates");
        }
        Change change = change(first, before.volatility(), last, after.volatility());
        boolean calibrated = before.premiumSource() != null;
        Double observed = calibrated ? b.calibrations().get(after.premiumSource()).observedPremium()
                .subtract(a.calibrations().get(before.premiumSource()).observedPremium()).doubleValue() : null;
        return new Attribution(origin.canonicalId(), a.valuationTime(), b.valuationTime(), a.knowledgeCut(), b.knowledgeCut(),
                a.option().id(), b.option().id(), a.context().id(), b.context().id(), change, observed,
                observed == null ? null : observed - change.exactModelChange(), calibrated);
    }

    public static List<Scenario> scenarios(State base, List<Shock> shocks) {
        if (shocks.size() > 64) throw new IllegalArgumentException("Too many pricing scenarios");
        var input = base.valuation().input();
        var vol = base.volatility();
        return shocks.stream().map(shock -> {
            if (!Double.isFinite(shock.elapsedYears()) || shock.elapsedYears() < 0) {
                throw new IllegalArgumentException("Invalid elapsed time");
            }
            var changed = new Input(input.model(), input.call(), input.underlying() + shock.coordinateChange(),
                    input.strike(), input.time() - shock.elapsedYears(), input.rate() + shock.rateChange(),
                    input.yield() + shock.yieldChange());
            double changedVol = vol + shock.volatilityChange();
            var value = BlackScholesFormula.prepare(changed).evaluate(changedVol);
            return new Scenario(shock, value, change(input, vol, changed, changedVol));
        }).toList();
    }

    public static Change change(Input initial, double initialVol, Input end, double endVol) {
        if (initial.model() != end.model() || initial.call() != end.call() || initial.strike() != end.strike()) {
            throw new IllegalArgumentException("Incompatible attribution coordinates");
        }
        var before = BlackScholesFormula.prepare(initial).evaluate(initialVol);
        double exact = BlackScholesFormula.prepare(end).price(endVol) - before.price();
        var g = before.greeks();
        if (g == null) return new Change(exact, null, null);
        double dx = end.underlying() - initial.underlying();
        double dv = endVol - initialVol;
        double dt = initial.time() - end.time();
        double dr = end.rate() - initial.rate();
        double dq = end.yield() - initial.yield();
        double delta = g.delta() * dx;
        double gamma = .5 * g.gamma() * dx * dx;
        double vega = g.vega() * dv;
        double theta = g.theta() * dt;
        double rho = g.rho() * dr;
        double yield = initial.model() == BLACK_SCHOLES_MERTON ? -initial.time() * initial.underlying() * g.delta() * dq : 0;
        double vanna = g.vanna() * dx * dv;
        double volga = .5 * g.volga() * dv * dv;
        double charm = g.charm() * dx * dt;
        double first = delta + vega + theta + rho + yield;
        double second = first + gamma + vanna + volga + charm;
        if (!Double.isFinite(second) || !Double.isFinite(exact - second)) return new Change(exact, null, null);
        return new Change(exact, new Components(delta, gamma, vega, theta, rho, yield, vanna, volga, charm, first, second), exact - second);
    }
}
