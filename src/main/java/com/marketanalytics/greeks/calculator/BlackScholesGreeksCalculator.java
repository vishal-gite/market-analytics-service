package com.marketanalytics.greeks.calculator;

import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.greeks.model.OptionGreeks;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class BlackScholesGreeksCalculator {

    public BlackScholesGreeksCalculator() {}

    // Compatibility constructor for existing direct callers.
    public BlackScholesGreeksCalculator(DeltaCalculator delta, GammaCalculator gamma, ThetaCalculator theta,
                                        VegaCalculator vega, RhoCalculator rho) {}

    public OptionGreeks calculateAnalytical(GreeksInput input) {
        validateInput(input);
        double underlying = input.pricingModelType() == PricingModelType.BLACK_76
                ? input.forwardPrice().doubleValue() : input.spotPrice().doubleValue();
        var valuation = evaluate(input, underlying, input.timeToExpiryYears(), input.riskFreeRate(), input.impliedVolatility());
        var g = valuation.greeks();
        if (g == null || valuation.d1() == null || valuation.d2() == null) {
            throw new IllegalArgumentException("Greeks outside supported interior");
        }
        var convention = input.convention();
        return new OptionGreeks(g.delta(), g.gamma(), g.thetaPerDay(convention.thetaDayCountBasis()), g.theta(),
                g.vega() * convention.vegaUnit().scaleFactor(), g.vega(),
                g.rho() * convention.rhoUnit().scaleFactor(), g.rho(), valuation.d1(), valuation.d2(), convention);
    }

    public OptionGreeks calculateFiniteDifferenceApproximation(GreeksInput input) {
        validateInput(input);
        double spot = input.spotPrice().doubleValue();
        double strike = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double q = input.dividendYield();
        double sigma = input.impliedVolatility();
        GreeksConvention convention = input.convention();
        boolean black76 = input.pricingModelType() == PricingModelType.BLACK_76;
        double underlying = black76 ? input.forwardPrice().doubleValue() : spot;

        double dUnderlying = Math.min(underlying * .5, Math.max(0.01, underlying * 1e-4));
        double dSigma = Math.min(1e-4, sigma * .5);
        double dRate = 1e-4;
        double dTime = Math.min(t * 1e-3, 1e-4);

        double center = theoreticalPrice(input, spot, underlying, strike, t, r, q, sigma);
        double up = theoreticalPrice(
                input, black76 ? spot : spot + dUnderlying,
                black76 ? underlying + dUnderlying : underlying,
                strike, t, r, q, sigma
        );
        double down = theoreticalPrice(
                input, black76 ? spot : spot - dUnderlying,
                black76 ? underlying - dUnderlying : underlying,
                strike, t, r, q, sigma
        );
        double delta = (up - down) / (2.0 * dUnderlying);
        double gamma = (up - 2.0 * center + down) / (dUnderlying * dUnderlying);

        double volUp = theoreticalPrice(input, spot, underlying, strike, t, r, q, sigma + dSigma);
        double volDown = theoreticalPrice(input, spot, underlying, strike, t, r, q, sigma - dSigma);
        double vegaRaw = (volUp - volDown) / (2.0 * dSigma);
        double vegaScaled = vegaRaw * convention.vegaUnit().scaleFactor();

        double rateUp = theoreticalPrice(input, spot, underlying, strike, t, r + dRate, q, sigma);
        double rateDown = theoreticalPrice(input, spot, underlying, strike, t, r - dRate, q, sigma);
        double rhoRaw = (rateUp - rateDown) / (2.0 * dRate);
        double rhoScaled = rhoRaw * convention.rhoUnit().scaleFactor();

        double shorterTime = theoreticalPrice(input, spot, underlying, strike, t - dTime, r, q, sigma);
        double longerTime = theoreticalPrice(input, spot, underlying, strike, t + dTime, r, q, sigma);
        double thetaAnnual = (shorterTime - longerTime) / (2.0 * dTime);
        double thetaDaily = thetaAnnual / convention.thetaDayCountBasis();

        double sqrtT = Math.sqrt(t);
        double d1 = black76
                ? (Math.log(underlying / strike) + 0.5 * sigma * sigma * t) / (sigma * sqrtT)
                : (Math.log(spot / strike) + (r - q + 0.5 * sigma * sigma) * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;
        return new OptionGreeks(
                delta, gamma, thetaDaily, thetaAnnual, vegaScaled, vegaRaw,
                rhoScaled, rhoRaw, d1, d2, convention
        );
    }

    private static BlackScholesFormula.Prepared prepare(GreeksInput input, double coordinate, double time, double rate) {
        return BlackScholesFormula.prepare(new BlackScholesFormula.Input(input.pricingModelType(), input.isCall(),
                coordinate, input.strikePrice().doubleValue(), time, rate, input.dividendYield()));
    }

    private static BlackScholesFormula.Valuation evaluate(GreeksInput input, double coordinate, double time,
                                                          double rate, double sigma) {
        return prepare(input, coordinate, time, rate).evaluate(sigma);
    }

    private double theoreticalPrice(GreeksInput input, double spot, double forward, double strike,
                                    double time, double rate, double yield, double sigma) {
        return prepare(input, input.pricingModelType() == PricingModelType.BLACK_76 ? forward : spot, time, rate)
                .price(sigma);
    }

    private void validateInput(GreeksInput input) {
        Objects.requireNonNull(input, "input cannot be null");
        if (input.spotPrice().signum() <= 0
                || input.strikePrice().signum() <= 0
                || !Double.isFinite(input.timeToExpiryYears())
                || input.timeToExpiryYears() <= 0.0
                || !Double.isFinite(input.riskFreeRate())
                || !Double.isFinite(input.dividendYield())
                || !Double.isFinite(input.impliedVolatility())
                || input.impliedVolatility() <= 0.0) {
            throw new IllegalArgumentException("Greeks input has non-positive or non-finite pricing parameters");
        }
        if (input.pricingModelType() == PricingModelType.BLACK_76
                && (input.forwardPrice() == null || input.forwardPrice().signum() <= 0)) {
            throw new IllegalArgumentException("Black-76 Greeks require a positive forward price");
        }
    }
}
