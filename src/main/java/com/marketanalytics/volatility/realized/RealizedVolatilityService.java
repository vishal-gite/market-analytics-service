package com.marketanalytics.volatility.realized;

import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.client.MarketDataHistoricalCandleClient;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.realized.LogReturnCalculator.BarReturnObservation;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.marketanalytics.volatility.realized.LogReturnCalculator.SanitizedReturnSeries;
import com.marketanalytics.volatility.realized.RollingVolatilityCalculator.CloseToCloseEstimate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Orchestrates rolling OHLC bar histories and all five Realized Volatility estimators
 * across configured descriptive lookback windows.
 */
@Service
public class RealizedVolatilityService {

    private record SeriesKey(String underlyingSymbol, String timeframeCode) {}

    private final LogReturnCalculator logReturnCalculator;
    private final MarketDataHistoricalCandleClient historicalCandleClient;
    private final RollingVolatilityCalculator closeToCloseCalculator;
    private final ParkinsonVolatilityCalculator parkinsonCalculator;
    private final GarmanKlassVolatilityCalculator garmanKlassCalculator;
    private final RogersSatchellVolatilityCalculator rogersSatchellCalculator;
    private final YangZhangVolatilityCalculator yangZhangCalculator;

    private final List<Integer> configuredRollingWindows;
    private final int tradingDaysPerYear;
    private final int tradingMinutesPerDay;
    private final int maxRetainedBarsPerSeries;

    // Stores chronological non-synthetic bars keyed by bucketStartTime
    private final ConcurrentHashMap<SeriesKey, NavigableMap<Instant, OhlcBarObservation>> barStore = new ConcurrentHashMap<>();

    public RealizedVolatilityService(
            LogReturnCalculator logReturnCalculator,
            MarketDataHistoricalCandleClient historicalCandleClient,
            RollingVolatilityCalculator closeToCloseCalculator,
            ParkinsonVolatilityCalculator parkinsonCalculator,
            GarmanKlassVolatilityCalculator garmanKlassCalculator,
            RogersSatchellVolatilityCalculator rogersSatchellCalculator,
            YangZhangVolatilityCalculator yangZhangCalculator,
            @Value("${analytics.volatility.realized-windows:5,15,30,60}") List<Integer> configuredRollingWindows,
            @Value("${analytics.volatility.trading-days-per-year:252}") int tradingDaysPerYear,
            @Value("${analytics.volatility.trading-minutes-per-day:375}") int tradingMinutesPerDay,
            @Value("${analytics.volatility.max-retained-bars:1500}") int maxRetainedBarsPerSeries
    ) {
        this.logReturnCalculator = logReturnCalculator;
        this.historicalCandleClient = historicalCandleClient;
        this.closeToCloseCalculator = closeToCloseCalculator;
        this.parkinsonCalculator = parkinsonCalculator;
        this.garmanKlassCalculator = garmanKlassCalculator;
        this.rogersSatchellCalculator = rogersSatchellCalculator;
        this.yangZhangCalculator = yangZhangCalculator;
        this.configuredRollingWindows = (configuredRollingWindows == null || configuredRollingWindows.isEmpty())
                ? List.of(5, 15, 30, 60)
                : List.copyOf(configuredRollingWindows);
        this.tradingDaysPerYear = tradingDaysPerYear > 0 ? tradingDaysPerYear : 252;
        this.tradingMinutesPerDay = tradingMinutesPerDay > 0 ? tradingMinutesPerDay : 375;
        this.maxRetainedBarsPerSeries = Math.max(200, maxRetainedBarsPerSeries);
    }

    /**
     * Records a closed OHLC bar into the underlying's timeframe series.
     * Strictly ignores synthetic or unclosed bars.
     */
    public boolean recordCandleBar(String underlyingSymbol, OhlcBarObservation bar) {
        if (underlyingSymbol == null || bar == null || !bar.isValidRealTradedBar()) {
            return false;
        }
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        String normTf = bar.timeframeCode().trim().toLowerCase();
        SeriesKey key = new SeriesKey(normSymbol, normTf);

        NavigableMap<Instant, OhlcBarObservation> timeline = barStore.computeIfAbsent(
                key, k -> Collections.synchronizedNavigableMap(new TreeMap<>())
        );

        synchronized (timeline) {
            timeline.put(bar.bucketStartTime(), bar);
            while (timeline.size() > maxRetainedBarsPerSeries) {
                timeline.pollFirstEntry();
            }
        }
        return true;
    }

    public int loadHistoricalCandles(
            String underlyingSymbol,
            long instrumentToken,
            Instant from,
            Instant to,
            String timeframeCode
    ) {
        List<OhlcBarObservation> candles = historicalCandleClient.fetchCandles(
                instrumentToken,
                from,
                to,
                timeframeCode
        );
        int accepted = 0;
        for (OhlcBarObservation candle : candles) {
            if (recordCandleBar(underlyingSymbol, candle)) {
                accepted++;
            }
        }
        return accepted;
    }

    /**
     * Computes RealizedVolatilityResult across all configured windows (e.g., 5, 15, 30, 60) for a given timeframe.
     */
    public Map<Integer, RealizedVolatilityResult> computeAllConfiguredWindows(
            String underlyingSymbol,
            String timeframeCode
    ) {
        Map<Integer, RealizedVolatilityResult> results = new LinkedHashMap<>();
        for (int window : configuredRollingWindows) {
            results.put(window, computeForWindow(underlyingSymbol, timeframeCode, window));
        }
        return results;
    }

    /**
     * Computes all 5 Realized Volatility estimators for a specific rolling window and timeframe.
     */
    public RealizedVolatilityResult computeForWindow(
            String underlyingSymbol,
            String timeframeCode,
            int windowPeriods
    ) {
        return computeForWindow(underlyingSymbol, timeframeCode, windowPeriods, Map.of());
    }

    public RealizedVolatilityResult computeForWindow(String underlyingSymbol, String timeframeCode, int windowPeriods,
            Map<java.time.LocalDate, java.time.LocalDate> sessionPredecessors) {
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        String normTf = (timeframeCode == null || timeframeCode.isBlank()) ? "1m" : timeframeCode.trim().toLowerCase();
        SeriesKey key = new SeriesKey(normSymbol, normTf);

        NavigableMap<Instant, OhlcBarObservation> timeline = barStore.get(key);
        if (windowPeriods < 1) throw new IllegalArgumentException("Expected a positive lookback");
        int neededBars = (int) Math.min(maxRetainedBarsPerSeries, Math.max(2L, (long) windowPeriods + 1));
        List<OhlcBarObservation> rawSnapshot;
        if (timeline == null || timeline.isEmpty()) {
            rawSnapshot = List.of();
        } else {
            synchronized (timeline) {
                rawSnapshot = new ArrayList<>(neededBars);
                var bars = timeline.descendingMap().values().iterator();
                while (bars.hasNext() && rawSnapshot.size() < neededBars) rawSnapshot.add(bars.next());
                Collections.reverse(rawSnapshot);
            }
        }

        SanitizedReturnSeries sanitized = logReturnCalculator.buildSanitizedSeries(rawSnapshot, normTf, sessionPredecessors);
        List<OhlcBarObservation> validBars = sanitized.validBars();
        List<BarReturnObservation> returnObs = sanitized.returnObservations();

        double periodsPerYear = resolveAnnualizationPeriodsPerYear(normTf);
        List<String> flags = new ArrayList<>();

        if (sanitized.excludedSyntheticOrInvalidCount() > 0) {
            flags.add("EXCLUDED_SYNTHETIC_OR_INVALID_BARS:" + sanitized.excludedSyntheticOrInvalidCount());
        }

        boolean sufficient = validBars.size() >= windowPeriods;
        if (!sufficient) {
            flags.add("INSUFFICIENT_WINDOW_BARS:" + validBars.size() + "/" + windowPeriods);
        }

        List<OhlcBarObservation> trailingBars = validBars.size() > windowPeriods
                ? validBars.subList(validBars.size() - windowPeriods, validBars.size())
                : validBars;

        CloseToCloseEstimate c2c = closeToCloseCalculator.calculate(returnObs, periodsPerYear);
        if (c2c.sampleSize() < windowPeriods) {
            flags.add("INSUFFICIENT_ADJACENT_RETURNS:" + c2c.sampleSize() + "/" + windowPeriods);
        }
        flags.add("ADJACENT_RETURN_SAMPLES:" + c2c.sampleSize());
        Double parkinson = parkinsonCalculator.calculate(trailingBars, periodsPerYear);
        Double garmanKlass = garmanKlassCalculator.calculate(trailingBars, periodsPerYear);
        Double rogersSatchell = rogersSatchellCalculator.calculate(trailingBars, periodsPerYear);
        Double yangZhang = LogReturnCalculator.isDaily(normTf) && c2c.sampleSize() == validBars.size() - 1
                ? yangZhangCalculator.calculate(validBars, periodsPerYear) : null;

        Double latestOneBarReturn = !returnObs.isEmpty()
                ? returnObs.getLast().intradayCloseToCloseReturn()
                : null;

        if (latestOneBarReturn != null && !Double.isFinite(latestOneBarReturn)) latestOneBarReturn = null;

        Double cumulativeWindowReturn = null;
        if (trailingBars.size() >= 2) {
            BigDecimal firstClose = trailingBars.getFirst().close();
            BigDecimal lastClose = trailingBars.getLast().close();
            double cum = logReturnCalculator.computeSimpleLogReturn(lastClose, firstClose);
            if (!Double.isNaN(cum)) {
                cumulativeWindowReturn = cum;
            }
        }

        Instant now = Instant.now();
        Instant windowStart = !trailingBars.isEmpty() ? trailingBars.getFirst().bucketStartTime() : now;
        Instant marketAsOf = !trailingBars.isEmpty() ? trailingBars.getLast().bucketEndTime() : now;

        return new RealizedVolatilityResult(
                normSymbol,
                normTf,
                windowPeriods,
                trailingBars.size(),
                periodsPerYear,
                c2c.sampleAnnualizedVol(),
                c2c.zeroMeanAnnualizedVol(),
                parkinson,
                garmanKlass,
                rogersSatchell,
                yangZhang,
                latestOneBarReturn,
                cumulativeWindowReturn,
                sanitized.latestOvernightGapReturn(),
                sufficient,
                sanitized.excludedSyntheticOrInvalidCount(),
                windowStart,
                marketAsOf,
                now,
                flags
        );
    }

    /**
     * Computes horizon log return ln(P_t / P_{t - horizonMinutes}) from the 1-minute bar series (for 1m, 5m, 15m, 30m returns).
     */
    public Optional<Double> computeHorizonLogReturn(String underlyingSymbol, int horizonMinutes) {
        if (horizonMinutes <= 0 || horizonMinutes >= maxRetainedBarsPerSeries) {
            return Optional.empty();
        }
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        NavigableMap<Instant, OhlcBarObservation> timeline = barStore.get(new SeriesKey(normSymbol, "1m"));
        if (timeline == null) {
            return Optional.empty();
        }
        OhlcBarObservation latest;
        OhlcBarObservation prior;
        synchronized (timeline) {
            if (timeline.size() <= horizonMinutes) return Optional.empty();
            var bars = timeline.descendingMap().values().iterator();
            latest = bars.next();
            prior = latest;
            for (int i = 0; i <= horizonMinutes; i++) {
                if (!prior.bucketStartTime().plus(1, ChronoUnit.MINUTES).equals(prior.bucketEndTime())
                        || !latest.tradingDateIst().equals(prior.tradingDateIst())) {
                    return Optional.empty();
                }
                if (i < horizonMinutes) {
                    var previous = bars.next();
                    if (!previous.bucketEndTime().equals(prior.bucketStartTime())) return Optional.empty();
                    prior = previous;
                }
            }
        }
        double ret = logReturnCalculator.computeSimpleLogReturn(latest.close(), prior.close());
        return Double.isFinite(ret) ? Optional.of(ret) : Optional.empty();
    }

    public double resolveAnnualizationPeriodsPerYear(String timeframeCode) {
        if (timeframeCode == null) {
            return (double) tradingDaysPerYear * tradingMinutesPerDay;
        }
        if (LogReturnCalculator.isDaily(timeframeCode.trim())) return tradingDaysPerYear;
        return switch (timeframeCode.trim().toLowerCase()) {
            case "1m" -> (double) tradingDaysPerYear * tradingMinutesPerDay;
            case "5m" -> (double) tradingDaysPerYear * (tradingMinutesPerDay / 5.0);
            case "15m" -> (double) tradingDaysPerYear * (tradingMinutesPerDay / 15.0);
            case "30m" -> (double) tradingDaysPerYear * (tradingMinutesPerDay / 30.0);
            case "60m", "1h" -> (double) tradingDaysPerYear * (tradingMinutesPerDay / 60.0);
            default -> (double) tradingDaysPerYear * tradingMinutesPerDay;
        };
    }

    public List<Integer> getConfiguredRollingWindows() {
        return configuredRollingWindows;
    }
}
