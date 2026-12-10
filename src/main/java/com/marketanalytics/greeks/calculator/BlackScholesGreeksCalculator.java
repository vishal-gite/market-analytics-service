package com.marketanalytics.greeks.calculator;

import com.marketanalytics.greeks.calculator.RhoCalculator.RhoValues;
import com.marketanalytics.greeks.calculator.ThetaCalculator.ThetaValues;
import com.marketanalytics.greeks.calculator.VegaCalculator.VegaValues;
import com.marketanalytics.greeks.model.GreeksConvention;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.greeks.model.OptionGreeks;
import com.marketanalytics.pricing.blackscholes.NormalDistribution;
import com.marketanalytics.pricing.model.PricingModelType;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class BlackScholesGreeksCalculator {

    private final DeltaCalculator deltaCalculator;
    private final GammaCalculator gammaCalculator;
    private final ThetaCalculator thetaCalculator;
    private final VegaCalculator vegaCalculator;
    private final RhoCalculator rhoCalculator;

    public BlackScholesGreeksCalculator(
            DeltaCalculator deltaCalculator,
            GammaCalculator gammaCalculator,
            ThetaCalculator thetaCalculator,
            VegaCalculator vegaCalculator,
            RhoCalculator rhoCalculator
    ) {
        this.deltaCalculator = deltaCalculator;
        this.gammaCalculator = gammaCalculator;
        this.thetaCalculator = thetaCalculator;
        this.vegaCalculator = vegaCalculator;
        this.rhoCalculator = rhoCalculator;
    }

    public OptionGreeks calculateAnalytical(GreeksInput input) {
        validateInput(input);
        if (input.pricingModelType() == PricingModelType.BLACK_76) {
            return calculateBlack76(input);
        }

        double spot = input.spotPrice().doubleValue();
        double strike = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double q = input.dividendYield();
        double sigma = input.impliedVolatility();
        GreeksConvention convention = input.convention();

        double sqrtT = Math.sqrt(t);
        double d1 = (Math.log(spot / strike) + (r - q + 0.5 * sigma * sigma) * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;

        double delta = deltaCalculator.calculate(input.optionType(), d1, q, t);
        double gamma = gammaCalculator.calculate(spot, d1, sigma, q, t);
        ThetaValues theta = thetaCalculator.calculate(
                input.optionType(), spot, strike, d1, d2, sigma, r, q, t, convention.thetaDayCountBasis()
        );
        VegaValues vega = vegaCalculator.calculate(spot, d1, q, t, convention.vegaUnit());
        RhoValues rho = rhoCalculator.calculate(input.optionType(), strike, d2, r, t, convention.rhoUnit());

        return new OptionGreeks(
                delta,
                gamma,
                theta.thetaPerDay(),
                theta.thetaAnnual(),
                vega.vegaPerIvPoint(),
                vega.vegaRaw(),
                rho.rhoPerRatePoint(),
                rho.rhoRaw(),
                d1,
                d2,
                convention
        );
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

        double dUnderlying = Math.max(0.01, underlying * 1e-4);
        double dSigma = 1e-4;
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
        double volDown = theoreticalPrice(input, spot, underlying, strike, t, r, q, Math.max(1e-5, sigma - dSigma));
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

    private OptionGreeks calculateBlack76(GreeksInput input) {
        double forward = input.forwardPrice().doubleValue();
        double strike = input.strikePrice().doubleValue();
        double t = input.timeToExpiryYears();
        double r = input.riskFreeRate();
        double sigma = input.impliedVolatility();
        double sqrtT = Math.sqrt(t);
        double d1 = (Math.log(forward / strike) + 0.5 * sigma * sigma * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;
        double discount = Math.exp(-r * t);
        double density = NormalDistribution.pdf(d1);
        double delta = discount * (input.isCall()
                ? NormalDistribution.cdf(d1)
                : -NormalDistribution.cdf(-d1));
        double gamma = discount * density / (forward * sigma * sqrtT);
        double vegaRaw = discount * forward * density * sqrtT;
        double optionPrice = theoreticalPrice(
                input, input.spotPrice().doubleValue(), forward, strike, t, r, input.dividendYield(), sigma
        );
        double thetaAnnual = -discount * forward * density * sigma / (2.0 * sqrtT) + r * optionPrice;
        double rhoRaw = -t * optionPrice;
        GreeksConvention convention = input.convention();
        return new OptionGreeks(
                delta,
                gamma,
                thetaAnnual / convention.thetaDayCountBasis(),
                thetaAnnual,
                vegaRaw * convention.vegaUnit().scaleFactor(),
                vegaRaw,
                rhoRaw * convention.rhoUnit().scaleFactor(),
                rhoRaw,
                d1,
                d2,
                convention
        );
    }

    private double theoreticalPrice(
            GreeksInput input,
            double spot,
            double forward,
            double strike,
            double t,
            double r,
            double q,
            double sigma
    ) {
        double sqrtT = Math.sqrt(t);
        if (input.pricingModelType() == PricingModelType.BLACK_76) {
            double d1 = (Math.log(forward / strike) + 0.5 * sigma * sigma * t) / (sigma * sqrtT);
            double d2 = d1 - sigma * sqrtT;
            double discount = Math.exp(-r * t);
            return input.isCall()
                    ? discount * (forward * NormalDistribution.cdf(d1) - strike * NormalDistribution.cdf(d2))
                    : discount * (strike * NormalDistribution.cdf(-d2) - forward * NormalDistribution.cdf(-d1));
        }

        double d1 = (Math.log(spot / strike) + (r - q + 0.5 * sigma * sigma) * t) / (sigma * sqrtT);
        double d2 = d1 - sigma * sqrtT;
        double discountSpot = Math.exp(-q * t);
        double discountStrike = Math.exp(-r * t);
        return input.isCall()
                ? spot * discountSpot * NormalDistribution.cdf(d1) - strike * discountStrike * NormalDistribution.cdf(d2)
                : strike * discountStrike * NormalDistribution.cdf(-d2) - spot * discountSpot * NormalDistribution.cdf(-d1);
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
