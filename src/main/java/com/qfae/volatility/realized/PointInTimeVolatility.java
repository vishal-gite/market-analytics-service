package com.qfae.volatility.realized;

import com.qfae.ingestion.shadow.CanonicalObservation;
import com.qfae.ingestion.shadow.CanonicalObservation.Binding;
import com.qfae.ingestion.shadow.CanonicalObservation.Candle;
import com.qfae.ingestion.shadow.CanonicalObservation.Correction;
import com.qfae.volatility.realized.LogReturnCalculator.BarReturnObservation;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

/** A bounded completed-bar calculation over an explicit calendar-derived slot schedule. */
public final class PointInTimeVolatility {
    public static final String VERSION = "realized-window-v3";
    private final RollingVolatilityCalculator rolling = new RollingVolatilityCalculator();
    private final ParkinsonVolatilityCalculator parkinson = new ParkinsonVolatilityCalculator();
    private final GarmanKlassVolatilityCalculator garmanKlass = new GarmanKlassVolatilityCalculator();
    private final RogersSatchellVolatilityCalculator rogersSatchell = new RogersSatchellVolatilityCalculator();
    private final YangZhangVolatilityCalculator yangZhang = new YangZhangVolatilityCalculator(rogersSatchell);

    public enum Status { COMPLETE, INSUFFICIENT, MISSING_COVERAGE, CONFLICTING_REVISIONS, INCOMPATIBLE_PERIODS, INCOMPATIBLE_BINDING }
    public enum Basis { ADJACENT_INTRADAY, SUCCESSIVE_TRADING_SESSIONS }
    /** The session ID and explicit interval come from the caller's verified calendar. */
    public record Slot(Instant start, Instant end, String sessionId) {
        public Slot {
            if (start == null || end == null || !start.isBefore(end) || sessionId == null || sessionId.isBlank()) {
                throw new IllegalArgumentException("Invalid expected slot");
            }
        }
    }
    public record Request(UUID instrument, String provider, String referenceGeneration, String datasetRevision,
                          String windowId, String timeFrame, Basis basis, Instant marketCut, Instant knowledgeCut,
                          double periodsPerYear, List<Slot> expected) {
        public Request {
            expected = List.copyOf(expected);
            if (instrument == null || !named(provider) || !named(referenceGeneration) || !named(datasetRevision)
                    || !named(windowId) || !named(timeFrame) || basis == null || marketCut == null || knowledgeCut == null
                    || knowledgeCut.isBefore(marketCut) || Candle.nominalSeconds(timeFrame) == 0
                    || !Double.isFinite(periodsPerYear) || periodsPerYear <= 0 || expected.size() > 4096
                    || (basis == Basis.SUCCESSIVE_TRADING_SESSIONS) != timeFrame.equals("ONE_DAY")) {
                throw new IllegalArgumentException("Invalid volatility window");
            }
            var nominal = Duration.ofSeconds(Candle.nominalSeconds(timeFrame));
            for (int i = 0; i < expected.size(); i++) {
                Slot slot = expected.get(i);
                if (slot.end().isAfter(marketCut)) throw new IllegalArgumentException("Slot after market cut");
                if (basis == Basis.ADJACENT_INTRADAY) {
                    int length = Duration.between(slot.start(), slot.end()).compareTo(nominal);
                    if (length > 0 || length < 0 && i != expected.size() - 1) {
                        throw new IllegalArgumentException("Non-final or oversized irregular intraday slot");
                    }
                }
                if (i == 0) continue;
                Slot prior = expected.get(i - 1);
                boolean sameSession = prior.sessionId().equals(slot.sessionId());
                if (prior.end().isAfter(slot.start())
                        || basis == Basis.SUCCESSIVE_TRADING_SESSIONS && sameSession
                        || basis == Basis.ADJACENT_INTRADAY && (!sameSession || !prior.end().equals(slot.start()))) {
                    throw new IllegalArgumentException("Incompatible slot sequence");
                }
            }
        }
    }
    public record Estimate(double annualVariance, double annualVolatility) {}
    public record Result(String formulaVersion, Request window, Status status, int bars, int returns,
                         Estimate closeToClose, Estimate parkinson, Estimate garmanKlass, Estimate rogersSatchell,
                         Estimate yangZhang, Double intradayRealizedVariance, List<UUID> revisions, List<Slot> matchedSlots) {
        public Coverage coverage() {
            return new Coverage(window.expected().size(), bars, returns,
                    window.expected().isEmpty() ? null : window.expected().getFirst().start(),
                    window.expected().isEmpty() ? null : window.expected().getLast().end(),
                    matchedSlots.isEmpty() ? null : matchedSlots.getFirst().start(),
                    matchedSlots.isEmpty() ? null : matchedSlots.getLast().end(),
                    window.expected().size() - matchedSlots.size(),
                    closeToClose == null ? 0 : returns, parkinson == null ? 0 : bars,
                    garmanKlass == null ? 0 : bars, rogersSatchell == null ? 0 : bars,
                    yangZhang == null ? 0 : returns, intradayRealizedVariance == null ? 0 : returns,
                    yangZhang == null ? null : revisions.getFirst(), window.periodsPerYear());
        }
    }
    public record Coverage(int requestedBars, int matchedBars, int adjacentReturns, Instant requestedStart,
                           Instant requestedEnd, Instant effectiveStart, Instant effectiveEnd, int missingBars,
                           int closeToCloseReturns, int parkinsonBars, int garmanKlassBars,
                           int rogersSatchellBars, int yangZhangSessionPairs, int realizedVarianceReturns,
                           UUID yangZhangPriorCloseRevision, double periodsPerYear) {}
    private record Versioned(int revision, Candle bar, Correction correction, Binding binding, UUID id) {
        boolean sameRevision(Versioned other) {
            return binding.equals(other.binding) && bar.equals(other.bar)
                    && java.util.Objects.equals(correction, other.correction);
        }
    }

    public Result calculate(Request window, List<CanonicalObservation> observations) {
        if (observations.size() > 65_536) throw new IllegalArgumentException("Input exceeds bounded correction window");
        var required = new HashMap<Instant, Slot>();
        for (Slot slot : window.expected()) required.put(slot.start(), slot);
        var selected = new HashMap<Instant, Versioned>();
        var conflicts = new java.util.HashSet<Instant>();
        var correctionIds = new HashMap<UUID, Correction>();
        for (var observation : observations) {
            if (!matches(window, observation)) continue;
            var correction = observation.body() instanceof Correction c ? c : null;
            Candle bar = correction != null ? correction.correctedCandle()
                    : observation.body() instanceof Candle c ? c : null;
            if (bar == null || !bar.timeFrame().equals(window.timeFrame())
                    || correction != null && correction.appliedAt().isAfter(window.knowledgeCut())) continue;
            var slot = required.get(bar.bucketStartTime());
            if (slot == null || bar.generatedAt().isAfter(window.knowledgeCut())) continue;
            if (correction != null) {
                var previousCorrection = correctionIds.putIfAbsent(correction.correctionId(), correction);
                if (previousCorrection != null && !previousCorrection.equals(correction)) {
                    return unavailable(window, Status.CONFLICTING_REVISIONS, List.of(), List.of(), 0);
                }
            }
            var next = new Versioned(correction == null ? 0 : correction.correctionSequence(), bar, correction,
                    observation.instrument(), observation.id());
            var previous = selected.get(slot.start());
            if (previous == null || next.revision() > previous.revision()) {
                selected.put(slot.start(), next);
                conflicts.remove(slot.start());
            } else if (next.revision() == previous.revision()) {
                if (!next.sameRevision(previous)) conflicts.add(slot.start());
                else if (next.id().compareTo(previous.id()) < 0) selected.put(slot.start(), next);
            }
        }
        var bars = new ArrayList<OhlcBarObservation>(selected.size());
        var ids = new ArrayList<UUID>(selected.size());
        var matched = new ArrayList<Slot>(selected.size());
        var returns = new ArrayList<BarReturnObservation>(selected.size());
        double sumSquares = 0;
        Binding binding = null;
        Binding priorBinding = null;
        OhlcBarObservation priorBar = null;
        boolean bindingConflict = false;
        for (Slot slot : window.expected()) {
            var version = selected.get(slot.start());
            if (version == null || conflicts.contains(slot.start()) || !slot.end().equals(version.bar().bucketEndTime())) {
                priorBar = null;
                continue;
            }
            var bar = version.bar();
            var ohlc = new OhlcBarObservation(0, window.basis() == Basis.SUCCESSIVE_TRADING_SESSIONS ? "1d" : window.timeFrame(),
                    bar.bucketStartTime(), bar.bucketEndTime(), bar.open(), bar.high(), bar.low(), bar.close(),
                    bar.volume(), bar.isClosed(), bar.isSynthetic());
            if (!ohlc.isValidRealTradedBar()) {
                priorBar = null;
                continue;
            }
            if (binding == null) binding = version.binding();
            if (!binding.equals(version.binding())) bindingConflict = true;
            if (priorBar != null && priorBinding.equals(version.binding())) {
                double r = LogReturnCalculator.logRatio(ohlc.close().doubleValue(), priorBar.close().doubleValue());
                sumSquares += r * r;
                returns.add(new BarReturnObservation(ohlc, r, 0, null, false));
            }
            bars.add(ohlc);
            ids.add(version.id());
            matched.add(slot);
            priorBar = ohlc;
            priorBinding = version.binding();
        }
        Status incomplete = !conflicts.isEmpty() ? Status.CONFLICTING_REVISIONS
                : bindingConflict ? Status.INCOMPATIBLE_BINDING
                : matched.size() != required.size() ? Status.MISSING_COVERAGE
                : matched.size() < 3 ? Status.INSUFFICIENT : null;
        if (incomplete != null) return unavailable(window, incomplete, matched, ids, returns.size());
        double annual = window.periodsPerYear();
        Slot last = window.expected().getLast();
        if (window.basis() == Basis.ADJACENT_INTRADAY
                && !Duration.between(last.start(), last.end()).equals(Duration.ofSeconds(Candle.nominalSeconds(window.timeFrame())))) {
            return new Result(VERSION, window, Status.INCOMPATIBLE_PERIODS, bars.size(), returns.size(),
                    null, null, null, null, null, Double.isFinite(sumSquares) ? sumSquares : null,
                    List.copyOf(ids), List.copyOf(matched));
        }
        return new Result(VERSION, window, Status.COMPLETE, bars.size(), returns.size(),
                estimate(rolling.calculate(returns, annual).sampleAnnualizedVol()),
                estimate(parkinson.calculate(bars, annual)), estimate(garmanKlass.calculate(bars, annual)),
                estimate(rogersSatchell.calculate(bars, annual)),
                window.basis() == Basis.SUCCESSIVE_TRADING_SESSIONS ? estimate(yangZhang.calculate(bars, annual)) : null,
                window.basis() == Basis.ADJACENT_INTRADAY && Double.isFinite(sumSquares) ? sumSquares : null,
                List.copyOf(ids), List.copyOf(matched));
    }

    private static boolean matches(Request w, CanonicalObservation o) {
        return o.quality().eligible() && w.instrument().equals(o.instrument().canonicalId())
                && w.provider().equals(o.instrument().provider())
                && w.referenceGeneration().equals(o.quality().referenceGeneration())
                && o.clocks().knownAt() != null && !o.clocks().knownAt().isAfter(w.knowledgeCut())
                && o.clocks().marketAt() != null && !o.clocks().marketAt().isAfter(w.marketCut());
    }

    public static Result conflicting(Request request) {
        return unavailable(request, Status.CONFLICTING_REVISIONS, List.of(), List.of(), 0);
    }

    private static Result unavailable(Request w, Status status, List<Slot> matched, List<UUID> revisions, int returns) {
        return new Result(VERSION, w, status, matched.size(), returns, null, null, null, null, null, null,
                List.copyOf(revisions), List.copyOf(matched));
    }

    private static Estimate estimate(Double vol) {
        return vol != null && Double.isFinite(vol * vol) ? new Estimate(vol * vol, vol) : null;
    }

    private static boolean named(String value) { return value != null && !value.isBlank(); }
}
