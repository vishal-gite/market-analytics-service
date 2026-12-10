package com.marketanalytics.pricing.service;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula.Input;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import org.junit.jupiter.api.Test;
import java.util.Random;
import static com.marketanalytics.pricing.model.PricingModelType.*;
import static com.marketanalytics.pricing.iv.SolverConvergenceStatus.*;
import static org.junit.jupiter.api.Assertions.*;

class EuropeanKernelTest {
    static final Input BASE = new Input(BLACK_SCHOLES_MERTON, true, 26000, 26000, 7.0 / 365, .065, 0);
    static final BrentImpliedVolatilitySolver SOLVER = new BrentImpliedVolatilitySolver(100, 1e-9, 0, 5);

    @Test
    void goldenPriceAndEightSensitivities() {
        var model = BlackScholesFormula.prepare(BASE);
        checkGolden(model.evaluate(.15), new double[]{231.9101494536, .5280609686, .0007368291,
                -17.7559837671, 14.3288023322, 2.5885952120, -.0013165353, .0033370261, -.0020010461});
        var iv = SOLVER.solve(BASE, 150.0);
        assertEquals(CONVERGED, iv.status());
        assertEquals(.0927728312, iv.impliedVolatility(), 1e-9);
        checkGolden(model.evaluate(iv.impliedVolatility()), new double[]{150, .5411976346, .0011879259,
                -11.9470322137, 14.2876910509, 2.6698073835, -.0038753546, .0144352298, -.0029322054});
    }

    private static void checkGolden(BlackScholesFormula.Valuation v, double[] expected) {
        var g = v.greeks();
        assertArrayEquals(expected, new double[]{v.price(), g.delta(), g.gamma(), g.thetaPerDay(365),
                g.vegaPerPoint(), g.rhoPerPoint(), g.vannaPerPoint(), g.volgaPerPointSquared(), g.charmPerDay(365)}, 1e-8);
    }

    @Test
    void smallPremiumRequiresVolatilityConvergenceAndTickUncertaintyIsSeparate() {
        var input = new Input(BLACK_SCHOLES_MERTON, true, 100, 115, 7.0 / 365, 0, 0);
        double premium = BlackScholesFormula.prepare(input).price(.20);
        assertEquals(1.23876e-7, premium, 1e-12);
        var solver = new BrentImpliedVolatilitySolver(100, 1e-6, 0, 5);
        var mathematical = solver.solve(input, premium);
        assertEquals(CONVERGED, mathematical.status());
        assertEquals(.20, mathematical.impliedVolatility(), 1e-7);
        assertNull(mathematical.halfTickVolatilityUncertainty());
        var tickUncertainty = solver.solve(input, premium, .05);
        assertEquals(UNIDENTIFIABLE, tickUncertainty.status());
        assertNull(tickUncertainty.impliedVolatility());
        assertTrue(tickUncertainty.halfTickVolatilityUncertainty() > .05);
    }

    @Test
    void localVegaUnderstatesTheHalfTickInverseIntervalNearTheUpperLimit() {
        var input = new Input(BLACK_76, true, 1, 1, 1, 0, 0);
        double premium = .9544997361036415856;
        var mathematical = SOLVER.solve(input, premium);
        assertEquals(4, mathematical.impliedVolatility(), 1e-8);
        var market = SOLVER.solve(input, premium, .00533);
        assertTrue(market.halfTickVolatilityUncertainty() < .05);
        assertEquals(UNIDENTIFIABLE, market.status());
        assertNull(market.impliedVolatility());
        assertEquals(CONVERGED, SOLVER.solve(input, premium, .00520).status());
    }

    @Test
    void marketPolicyRequiresATickAndKeepsItSeparateFromExactInversion() {
        var input = new Input(BLACK_76, true, 1, 1, 1, 0, 0);
        var tighter = new BrentImpliedVolatilitySolver(100, 1e-9, 0, 5, .001);
        double premium = .9544997361036415856;
        assertEquals(UNAVAILABLE, tighter.solveMarket(input, premium, null).status());
        assertEquals(UNIDENTIFIABLE, tighter.solveMarket(input, premium, .001).status());
        assertEquals(.001, tighter.solveMarket(input, premium, .001).marketPolicy().volatilityRadius());
        assertEquals(4, tighter.solve(input, premium).impliedVolatility(), 1e-8);
    }

    @Test
    void adjacentCoordinatesAndTinyTotalVolatilityRetainExtrinsicValue() {
        for (var mode : values()) {
            var input = new Input(mode, true, 100, Math.nextUp(100.0), 1, 0, 0);
            assertEquals(3.499830834789947e-16, BlackScholesFormula.prepare(input).price(1e-16), 1e-29);
            var put = new Input(mode, false, 100, input.strike(), 1, 0, 0);
            assertEquals(1.456083779868100e-14, BlackScholesFormula.prepare(put).price(1e-16), 1e-28);
        }
    }

    @Test
    void limitsTailsAndSolverDiagnostics() {
        var atm = new Input(BLACK_76, true, 100, 100, 1, -.02, .5);
        var model = BlackScholesFormula.prepare(atm);
        assertEquals(0, model.price(0));
        assertNull(model.evaluate(0).greeks());
        assertTrue(model.price(1e-12) > 0);
        assertEquals(0.5, NormalDistribution.cdf(0));
        assertEquals(6.22096057427178e-16, NormalDistribution.cdf(-8), 1e-22);
        assertTrue(NormalDistribution.cdf(-12) > 0);
        assertEquals(ZERO_VOL_LIMIT, SOLVER.solve(atm, 0.0).status());
        assertEquals(UPPER_LIMIT, SOLVER.solve(atm, model.upper()).status());
        assertEquals(OUT_OF_NO_ARBITRAGE_BOUNDS, SOLVER.solve(atm, model.upper() + 1).status());
        assertEquals(UNAVAILABLE, SOLVER.solve(atm, null).status());
        assertEquals(INVALID_INPUT, SOLVER.solve(atm, Double.NaN).status());
        assertThrows(IllegalArgumentException.class, () -> model.price(Double.POSITIVE_INFINITY));
        var expired = new Input(BLACK_76, false, 90, 100, 0, .05, 0);
        assertEquals(10, BlackScholesFormula.prepare(expired).price(.2));
        assertEquals(EXPIRED, SOLVER.solve(expired, 10.0).status());
        var cap = new BrentImpliedVolatilitySolver(10, 1e-9, .001, .1);
        assertEquals(BRACKET_MISS, cap.solve(atm, model.price(.2)).status());
        var one = new BrentImpliedVolatilitySolver(1, 1e-12, 0, 5);
        assertNull(one.solve(atm, model.price(.22)).impliedVolatility());
    }

    @Test
    void seededParityConvexityMonotonicityAndCoordinateEquivalence() {
        var random = new Random(5206);
        double maxModelError = 0;
        double maxIvError = 0;
        for (int i = 0; i < 400; i++) {
            double spot = 50 + 100 * random.nextDouble(), strike = 35 + 140 * random.nextDouble();
            double t = new double[]{1.0 / (365 * 24), 1.0 / 365, 7.0 / 365, 30.0 / 365, 1, 3}[i % 6];
            double rate = -.04 + .13 * random.nextDouble(), yield = .05 * random.nextDouble();
            double vol = .03 + 1.2 * random.nextDouble();
            double forward = spot * Math.exp((rate - yield) * t);
            for (boolean call : new boolean[]{true, false}) {
                var input = new Input(BLACK_SCHOLES_MERTON, call, spot, strike, t, rate, yield);
                var model = BlackScholesFormula.prepare(input);
                double value = model.price(vol);
                double fixedForward = BlackScholesFormula.prepare(
                        new Input(BLACK_76, call, forward, strike, t, rate, 0)).price(vol);
                maxModelError = Math.max(maxModelError, Math.abs(fixedForward - value));
                assertEquals(value, fixedForward, 1e-10);
                assertTrue(value >= model.lower() && value <= model.upper() + 1e-10);
                assertTrue(model.price(vol + .01) >= value - 1e-10);
                double left = BlackScholesFormula.prepare(new Input(input.model(), call, spot, strike - 1, t, rate, yield)).price(vol);
                double right = BlackScholesFormula.prepare(new Input(input.model(), call, spot, strike + 1, t, rate, yield)).price(vol);
                assertTrue(left + right >= 2 * value - 1e-10);
                assertTrue(call ? left >= right - 1e-10 : right >= left - 1e-10);
                var greeks = model.evaluate(vol).greeks();
                if (greeks.vega() > 1 && value > model.lower() + 1e-5 && value < model.upper() - 1e-5) {
                    var iv = SOLVER.solve(input, value);
                    assertTrue(iv.isSuccess(), () -> iv.status().name());
                    maxIvError = Math.max(maxIvError, Math.abs(vol - iv.impliedVolatility()));
                    assertEquals(vol, iv.impliedVolatility(), 1e-8);
                }
            }
        }
        System.out.printf(java.util.Locale.ROOT, "MODEL_EQ_MAX=%.3g CONDITIONED_IV_MAX=%.3g%n", maxModelError, maxIvError);
    }

    @Test
    void eightGreeksAgreeWithPriceDifferencesAtTwoStepSizes() {
        double[][] oracle = {
                {5.716695097350, .505757615010, .025679284083, -.014948025215, .251476201850,
                        .181459296075, .001985154800, -.000039016846, .000179619514},
                {6.402057434465, -.481523956580, .025679284083, -.026440907544, .251476201850,
                        -.220143908196, .001985154800, -.000039016846, .000093063322},
                {6.619416850829, .558471494256, .025866641109, -.021001434575, .253310981711,
                        -.026477667403, .000170867038, -.000015438573, -.000029344455},
                {5.615408840152, -.445536516422, .025866641109, -.020973927506, .253310981711,
                        -.022461635361, .000170867038, -.000015438573, -.000001837386}
        };
        int index = 0;
        for (var mode : values()) {
            for (boolean call : new boolean[]{true, false}) {
                var valuation = BlackScholesFormula.prepare(new Input(mode, call, 101, 100, .4, -.01, .032)).evaluate(.24);
                checkGolden(valuation, oracle[index++]);
                var g = valuation.greeks();
                for (double scale : new double[]{1, .5}) {
                    double dx = .04 * scale, ds = .0002 * scale, dt = .00002 * scale, dr = .00002 * scale;
                    double p = price(mode, call, 0, 0, 0, 0);
                    double xUp = price(mode, call, dx, 0, 0, 0), xDown = price(mode, call, -dx, 0, 0, 0);
                    double volUp = price(mode, call, 0, ds, 0, 0), volDown = price(mode, call, 0, -ds, 0, 0);
                    assertEquals(g.delta(), (xUp - xDown) / (2 * dx), 2e-6);
                    assertEquals(g.gamma(), (xUp + xDown - 2 * p) / (dx * dx), 2e-7);
                    assertEquals(g.vega(), (volUp - volDown) / (2 * ds), 2e-5);
                    assertEquals(g.volga(), (volUp + volDown - 2 * p) / (ds * ds), 2e-4);
                    assertEquals(g.theta(), mixed(mode, call, 0, 0, -dt, dt) / (2 * dt), 2e-5);
                    assertEquals(g.rho(), (price(mode, call, 0, 0, 0, dr) - price(mode, call, 0, 0, 0, -dr)) / (2 * dr), 2e-5);
                    assertEquals(g.vanna(), (mixed(mode, call, dx, ds, 0, 0) - mixed(mode, call, -dx, ds, 0, 0)) / (4 * dx * ds), 2e-5);
                    assertEquals(g.charm(), (mixed(mode, call, dx, 0, -dt, dt) - mixed(mode, call, -dx, 0, -dt, dt)) / (4 * dx * dt), 2e-5);
                }
            }
        }
    }

    private static double mixed(com.marketanalytics.pricing.model.PricingModelType mode, boolean call,
                                double x, double vol, double firstTime, double secondTime) {
        return price(mode, call, x, vol, firstTime, 0) - price(mode, call, x, -vol, secondTime, 0);
    }

    private static double price(com.marketanalytics.pricing.model.PricingModelType mode, boolean call,
                                double x, double vol, double time, double rate) {
        return BlackScholesFormula.prepare(new Input(mode, call, 101 + x, 100, .4 + time, -.01 + rate, .032))
                .price(.24 + vol);
    }

    private static com.marketanalytics.pricing.model.PricingModelType[] values() {
        return new com.marketanalytics.pricing.model.PricingModelType[]{BLACK_SCHOLES_MERTON, BLACK_76};
    }
}
