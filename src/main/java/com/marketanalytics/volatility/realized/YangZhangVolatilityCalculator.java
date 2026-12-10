package com.marketanalytics.volatility.realized;

import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Approach E: Yang-Zhang Realized Volatility Estimator.
 * Combines bar-to-bar open/close jumps, open-to-close variance, and Rogers-Satchell intraday range variance.
 */
@Component
public class YangZhangVolatilityCalculator {

    private static final Set<String> DAILY_TIMEFRAMES = Set.of("1d", "d", "1day", "day", "daily");
    private final RogersSatchellVolatilityCalculator rogersSatchellCalculator;

    public YangZhangVolatilityCalculator(RogersSatchellVolatilityCalculator rogersSatchellCalculator) {
        this.rogersSatchellCalculator = rogersSatchellCalculator;
    }

    public Double calculate(List<OhlcBarObservation> bars, double annualizationPeriodsPerYear) {
        if (bars == null || bars.size() < 3 || !Double.isFinite(annualizationPeriodsPerYear)
                || annualizationPeriodsPerYear <= 0.0) {
            return null;
        }
        if (bars.stream().anyMatch(bar -> bar == null || !bar.isValidRealTradedBar()
                || !DAILY_TIMEFRAMES.contains(bar.timeframeCode().trim().toLowerCase()))) {
            return null;
        }
        for (int i = 1; i < bars.size(); i++) {
            if (!bars.get(i).tradingDateIst().isAfter(bars.get(i - 1).tradingDateIst())) {
                return null;
            }
        }

        // We need pairs (prevBar, currBar) from index 1..bars.size()-1
        int n = bars.size() - 1;
        List<OhlcBarObservation> subBars = new ArrayList<>(n);
        double[] overnightOrJumpReturns = new double[n];
        double[] openToCloseReturns = new double[n];

        double sumOvernight = 0.0;
        double sumOpenToClose = 0.0;

        for (int i = 1; i < bars.size(); i++) {
            OhlcBarObservation prev = bars.get(i - 1);
            OhlcBarObservation curr = bars.get(i);
            subBars.add(curr);

            double ro = LogReturnCalculator.logRatio(curr.open().doubleValue(), prev.close().doubleValue());
            double rc = LogReturnCalculator.logRatio(curr.close().doubleValue(), curr.open().doubleValue());

            overnightOrJumpReturns[i - 1] = ro;
            openToCloseReturns[i - 1] = rc;

            sumOvernight += ro;
            sumOpenToClose += rc;
        }

        double meanOvernight = sumOvernight / (double) n;
        double meanOpenToClose = sumOpenToClose / (double) n;

        double sqDiffOvernight = 0.0;
        double sqDiffOpenToClose = 0.0;
        for (int j = 0; j < n; j++) {
            double dO = overnightOrJumpReturns[j] - meanOvernight;
            double dC = openToCloseReturns[j] - meanOpenToClose;
            sqDiffOvernight += (dO * dO);
            sqDiffOpenToClose += (dC * dC);
        }

        double varOvernight = sqDiffOvernight / (double) (n - 1);
        double varOpenToClose = sqDiffOpenToClose / (double) (n - 1);
        double varRogersSatchell = rogersSatchellCalculator.calculatePeriodVariance(subBars);
        if (!Double.isFinite(varOvernight) || !Double.isFinite(varOpenToClose)
                || !Double.isFinite(varRogersSatchell)) {
            return null;
        }

        double k = 0.34 / (1.34 + ((double) (n + 1) / (double) (n - 1)));
        double yzPeriodVariance = varOvernight + (k * varOpenToClose) + ((1.0 - k) * varRogersSatchell);

        if (!Double.isFinite(yzPeriodVariance) || yzPeriodVariance < 0.0) {
            return null;
        }
        double annual = yzPeriodVariance * annualizationPeriodsPerYear;
        return Double.isFinite(annual) ? Math.sqrt(annual) : null;
    }
}