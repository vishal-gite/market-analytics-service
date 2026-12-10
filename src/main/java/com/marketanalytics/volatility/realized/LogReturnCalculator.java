package com.marketanalytics.volatility.realized;

import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Computes logarithmic returns r_t = ln(P_t / P_{t-1}) from ordered non-synthetic OHLC bars.
 * Explicitly separates regular intraday session returns from overnight gap returns.
 */
@Component
public class LogReturnCalculator {

    public record OhlcBarObservation(
            long instrumentToken,
            String timeframeCode,
            Instant bucketStartTime,
            Instant bucketEndTime,
            BigDecimal open,
            BigDecimal high,
            BigDecimal low,
            BigDecimal close,
            long volume,
            boolean isClosed,
            boolean isSynthetic
    ) {
        public OhlcBarObservation {
            Objects.requireNonNull(timeframeCode, "timeframeCode cannot be null");
            Objects.requireNonNull(bucketStartTime, "bucketStartTime cannot be null");
            Objects.requireNonNull(bucketEndTime, "bucketEndTime cannot be null");
            Objects.requireNonNull(open, "open cannot be null");
            Objects.requireNonNull(high, "high cannot be null");
            Objects.requireNonNull(low, "low cannot be null");
            Objects.requireNonNull(close, "close cannot be null");
        }

        public LocalDate tradingDateIst() {
            return bucketStartTime.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();
        }

        public boolean isValidRealTradedBar() {
            return isClosed
                    && !isSynthetic
                    && bucketStartTime.isBefore(bucketEndTime)
                    && finitePositive(open) && finitePositive(high) && finitePositive(low) && finitePositive(close)
                    && open.compareTo(BigDecimal.ZERO) > 0
                    && high.compareTo(BigDecimal.ZERO) > 0
                    && low.compareTo(BigDecimal.ZERO) > 0
                    && close.compareTo(BigDecimal.ZERO) > 0
                    && high.compareTo(low) >= 0
                    && high.compareTo(open) >= 0
                    && high.compareTo(close) >= 0
                    && low.compareTo(open) <= 0
                    && low.compareTo(close) <= 0;
        }
    }

    public record BarReturnObservation(
            OhlcBarObservation bar,
            double intradayCloseToCloseReturn,
            double openToCloseReturn,
            Double overnightOpenToPrevCloseReturn,
            boolean sessionBoundaryBar
    ) {}

    public record SanitizedReturnSeries(
            List<OhlcBarObservation> validBars,
            List<BarReturnObservation> returnObservations,
            int excludedSyntheticOrInvalidCount,
            Double latestOvernightGapReturn
    ) {}

    public SanitizedReturnSeries buildSanitizedSeries(List<OhlcBarObservation> rawBars, String expectedTimeframeCode) {
        return buildSanitizedSeries(rawBars, expectedTimeframeCode, java.util.Map.of());
    }

    /** The supplied predecessor dates must come from a verified, gap-aware trading calendar. */
    public SanitizedReturnSeries buildSanitizedSeries(List<OhlcBarObservation> rawBars, String expectedTimeframeCode,
                                                       java.util.Map<LocalDate, LocalDate> sessionPredecessors) {
        if (rawBars == null || rawBars.isEmpty()) {
            return new SanitizedReturnSeries(List.of(), List.of(), 0, null);
        }

        List<OhlcBarObservation> validSorted = new ArrayList<>(rawBars.size());
        int excluded = 0;

        for (OhlcBarObservation candidate : rawBars) {
            if (candidate == null || !candidate.isValidRealTradedBar()) {
                excluded++;
                continue;
            }
            if (expectedTimeframeCode != null && !expectedTimeframeCode.equalsIgnoreCase(candidate.timeframeCode())) {
                // Prevent mixing 1m and 5m bars in the same return series (Section 24 pitfall guard)
                excluded++;
                continue;
            }
            validSorted.add(candidate);
        }

        validSorted.sort(Comparator.comparing(OhlcBarObservation::bucketStartTime));

        // Deduplicate by exact bucketStartTime
        List<OhlcBarObservation> deduplicated = new ArrayList<>(validSorted.size());
        Instant lastBucketStart = null;
        for (OhlcBarObservation bar : validSorted) {
            if (lastBucketStart != null && lastBucketStart.equals(bar.bucketStartTime())) {
                deduplicated.set(deduplicated.size() - 1, bar);
            } else {
                deduplicated.add(bar);
                lastBucketStart = bar.bucketStartTime();
            }
        }

        List<BarReturnObservation> returnObs = new ArrayList<>(Math.max(0, deduplicated.size()));
        Double latestOvernightReturn = null;

        for (int i = 0; i < deduplicated.size(); i++) {
            OhlcBarObservation curr = deduplicated.get(i);
            double open = curr.open().doubleValue();
            double close = curr.close().doubleValue();
            double openToClose = logRatio(close, open);

            if (i == 0) {
                returnObs.add(new BarReturnObservation(curr, Double.NaN, openToClose, null, false));
                continue;
            }

            OhlcBarObservation prev = deduplicated.get(i - 1);
            double prevClose = prev.close().doubleValue();
            boolean newSessionDay = !curr.tradingDateIst().equals(prev.tradingDateIst());

            if (newSessionDay) {
                boolean daily = isDaily(expectedTimeframeCode);
                boolean adjacent = prev.tradingDateIst().equals(sessionPredecessors.get(curr.tradingDateIst()));
                Double overnightJump = !daily || adjacent ? logRatio(open, prevClose) : null;
                latestOvernightReturn = overnightJump;
                double closeToClose = daily && adjacent ? logRatio(close, prevClose) : Double.NaN;
                returnObs.add(new BarReturnObservation(curr, closeToClose, openToClose, overnightJump, true));
            } else {
                double closeToClose = prev.bucketEndTime().equals(curr.bucketStartTime())
                        ? logRatio(close, prevClose) : Double.NaN;
                returnObs.add(new BarReturnObservation(curr, closeToClose, openToClose, null, false));
            }
        }

        return new SanitizedReturnSeries(
                List.copyOf(deduplicated),
                List.copyOf(returnObs),
                excluded,
                latestOvernightReturn
        );
    }

    static boolean isDaily(String timeframe) {
        return timeframe != null && switch (timeframe.toLowerCase(java.util.Locale.ROOT)) {
            case "1d", "d", "1day", "day", "daily" -> true;
            default -> false;
        };
    }

    public double computeSimpleLogReturn(BigDecimal currentPrice, BigDecimal priorPrice) {
        if (currentPrice == null || priorPrice == null
                || currentPrice.compareTo(BigDecimal.ZERO) <= 0
                || priorPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return Double.NaN;
        }
        return logRatio(currentPrice.doubleValue(), priorPrice.doubleValue());
    }
    private static boolean finitePositive(BigDecimal value) {
        return value.doubleValue() > 0 && Double.isFinite(value.doubleValue());
    }

    public static double logRatio(double numerator, double denominator) {
        if (!Double.isFinite(numerator) || !Double.isFinite(denominator) || numerator <= 0 || denominator <= 0) {
            return Double.NaN;
        }
        double change = numerator - denominator;
        return Math.abs(change) <= .5 * denominator ? Math.log1p(change / denominator)
                : Math.log(numerator) - Math.log(denominator);
    }
}
