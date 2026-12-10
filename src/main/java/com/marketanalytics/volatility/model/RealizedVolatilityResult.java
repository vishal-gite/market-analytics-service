package com.marketanalytics.volatility.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Immutable output of the Realized Volatility Engine for a specific underlying, bar interval, and rolling window.
 * Exposes all five OHLC/Close estimators alongside intraday and overnight return diagnostics.
 */
public record RealizedVolatilityResult(
        String underlyingSymbol,
        String barTimeframeCode,
        int windowPeriods,
        int observedValidBarsCount,
        double annualizationPeriodsPerYear,
        Double closeToCloseSampleAnnualized,
        Double closeToCloseZeroMeanAnnualized,
        Double parkinsonAnnualized,
        Double garmanKlassAnnualized,
        Double rogersSatchellAnnualized,
        Double yangZhangAnnualized,
        Double latestOneBarLogReturn,
        Double cumulativeWindowLogReturn,
        Double latestOvernightGapLogReturn,
        boolean sufficientObservations,
        int excludedSyntheticBarsCount,
        Instant windowStartTimestamp,
        Instant marketAsOfTimestamp,
        Instant calculatedAt,
        List<String> qualityFlags
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public RealizedVolatilityResult {
        Objects.requireNonNull(underlyingSymbol, "underlyingSymbol cannot be null");
        Objects.requireNonNull(barTimeframeCode, "barTimeframeCode cannot be null");
        Objects.requireNonNull(marketAsOfTimestamp, "marketAsOfTimestamp cannot be null");
        Objects.requireNonNull(calculatedAt, "calculatedAt cannot be null");
        qualityFlags = qualityFlags != null ? List.copyOf(qualityFlags) : List.of();
    }

    /**
     * Returns the primary baseline realized volatility (unbiased sample Close-to-Close).
     */
    public Double primaryRealizedVolatility() {
        return closeToCloseSampleAnnualized;
    }

    /**
     * Returns the preferred range-aware OHLC volatility estimator (Yang-Zhang if available, else Garman-Klass or Parkinson).
     */
    public Double compositeOhlcRealizedVolatility() {
        if (yangZhangAnnualized != null) {
            return yangZhangAnnualized;
        }
        if (garmanKlassAnnualized != null) {
            return garmanKlassAnnualized;
        }
        return parkinsonAnnualized;
    }
}