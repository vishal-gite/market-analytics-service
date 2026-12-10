package com.marketanalytics.ingestion.shadow;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;
import static com.marketanalytics.pricing.model.PricingModelType.BLACK_SCHOLES_MERTON;
import static com.marketanalytics.pricing.service.AlignedOptionValuation.PremiumSource.MID;

import com.marketanalytics.futures.basis.ImpliedCarryCalculator;
import com.marketanalytics.futures.basis.ParityForwardCalculator;
import com.marketanalytics.liquidity.depth.DepthImbalanceCalculator;
import com.marketanalytics.liquidity.depth.MicropriceCalculator;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
import com.marketanalytics.pricing.service.PremiumAttribution;
import com.marketanalytics.volatility.implied.PointInTimeSurface;
import java.math.BigDecimal;
import java.math.MathContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;

/** Bounded worker for a configured universe. It never converts shard positions into source watermarks. */
final class ChainCutAnalytics {
    private static final String CONFIG = "chain-live-shadow-v1";
    private static final Duration FRESH = Duration.ofSeconds(5);
    private static final Duration SKEW = Duration.ofSeconds(1);
    private static final MathContext DECIMAL = MathContext.DECIMAL128;
    private static final AlignedOptionValuation.Policy POLICY =
            new AlignedOptionValuation.Policy(FRESH, FRESH, SKEW, FRESH, new BigDecimal("50"), true, false);
    private final AlignedOptionValuation valuation;
    private final DepthImbalanceCalculator imbalance = new DepthImbalanceCalculator();
    private final MicropriceCalculator microprice = new MicropriceCalculator();
    private final ImpliedCarryCalculator carry = new ImpliedCarryCalculator();

    ChainCutAnalytics(AlignedOptionValuation valuation) {
        this.valuation = valuation;
    }

    record Input(UUID observationId, UUID instrumentId, String provider, String topic, int partition,
                 String offset, Instant eventAt, Instant knownAt) {
        static Input of(CanonicalObservation observation) {
            var source = observation.source();
            return new Input(observation.id(), observation.instrument().canonicalId(), observation.instrument().provider(),
                    source.topic(), source.partition(), Long.toString(source.offset()),
                    observation.clocks().marketAt(), observation.clocks().knownAt());
        }
    }
    record Premium(String source, String observedInrPerUnit, Double impliedVolatilityDecimal, String convergence,
                   Double residualInrPerUnit, Double halfTickVolatilityUncertainty,
                   com.marketanalytics.pricing.iv.ImpliedVolatilityResult.MarketPolicy marketPolicy,
                   BlackScholesFormula.Greeks rawGreeksPerUnit) {}
    record Book(String status, String bidInrPerUnit, String askInrPerUnit, String midInrPerUnit,
                String spreadInrPerUnit, String relativeSpread, String spreadTicks,
                String bidVisibleQuantity, String askVisibleQuantity, int bidLevels, int askLevels,
                Double topImbalance, Double visibleImbalance, String micropriceInrPerUnit, long ageMillis) {}
    record Changes(String rawOiChange, String rawVolumeDelta, String volumeStatus, long intervalMillis, Input baseline) {}
    record Leg(UUID contract, String strikeInr, Side side, String specVersion, Integer lotSize, String tickSize,
               String lastTradedInrPerUnit, Instant lastTradedAt, String rawOpenInterest, String rawCumulativeVolume,
               Reason valuationQuality, List<Premium> premiums, Book book, Input input, Changes changes) {}
    record Future(UUID contract, Instant maturity, String futuresInrPerUnit, String spotInrPerUnit, String basisInrPerUnit,
                  String relativeBasis, Double annualizedLogCarry, Double theoreticalForwardInrPerUnit,
                  String spreadFromPriorMaturityInrPerUnit, Input input) {}
    record Coverage(int expected, int observed, int eligible, int missingShards, int unknownOpenInterest,
                    int unknownVolume, boolean sourcePrefixVerified, String cohortScope) {}
    record Exposure(Side side, int eligible, int expected, String coordinate, String rule, String unitReference,
                    BigDecimal grossAbsoluteDelta, BigDecimal grossGamma, BigDecimal grossVegaPerPoint,
                    BigDecimal grossThetaPerYear) {}
    record ScenarioSet(UUID contract, String origin, List<PremiumAttribution.Scenario> results) {}
    record AttributionPoint(UUID contract, String specVersion, BlackScholesFormula.Input input, double volatility,
                            String marketPremiumInrPerUnit, Input option, Input context) {}
    record Prior(Instant marketCut, Instant knowledgeCut, String referenceGeneration, List<AttributionPoint> points) {}
    record Attribution(UUID contract, Instant startingMarketCut, Instant startingKnowledgeCut, Input startingOption,
                       Input startingContext, PremiumAttribution.Change change, double observedPremiumChange,
                       double marketResidual, String origin) {}
    record Calculation(Envelope event, Prior next) {}
    record ShardPosition(String route, String observedShardPrefix) {}
    record Summary(UUID underlying, Instant expiry, String exchange, String segment, Coverage coverage,
                   List<Leg> legs, List<Future> futures, List<ParityForwardCalculator.Band> parity,
                   String observedOiPcr, String putRawOi, String callRawOi, String quantityQuality,
                   String atmSpotStrikeInr, PointInTimeSurface.Value localAtm, List<PointInTimeSurface.Flag> surfaceFlags,
                   Input spotContext, List<String> missingRoutes, List<UUID> missingContracts,
                   List<ShardPosition> observedShardPositions, List<Exposure> grossExposures, List<ScenarioSet> scenarios,
                   List<Attribution> attributions, String surfaceCompleteness) {}
    record Envelope(int schemaVersion, String eventType, UUID eventId, String logicalKey, UUID revisionId,
                    String authority, Instant eventAt, Instant cutoffAt, Instant knowledgeCut, Instant inputKnownAt,
                    Instant calculatedAt, Instant durablyAvailableAt, String timeMode, String formulaVersion,
                    String calculationConfigHash, String referenceSnapshotId, String topologyEpoch,
                    String completeness, List<String> reasons, boolean eligibleForPointInTime, Summary payload) {}

    Calculation calculate(ChainCutCoordinator.Pending active, Instant now, Prior prior) {
        var cut = active.cut();
        if (active.conflict()) return new Calculation(unavailable(active, now), null);
        var captures = active.captures().values();
        var spots = captures.stream().map(ChainCut.Capture::spot).filter(Objects::nonNull).distinct().toList();
        var spot = spots.size() == 1 ? spots.getFirst() : null;
        var options = new TreeMap<UUID, CanonicalObservation>();
        var baselines = new java.util.HashMap<UUID, CanonicalObservation>();
        for (var part : captures) {
            for (var quote : part.options()) {
                if (options.putIfAbsent(quote.instrument().canonicalId(), quote) != null) {
                    return new Calculation(unavailable(active, now), null);
                }
            }
            for (var baseline : part.baselines()) baselines.put(baseline.instrument().canonicalId(), baseline);
        }
        var legs = new ArrayList<Leg>();
        var priceResults = new ArrayList<AlignedOptionValuation.Result>();
        var oi = new EnumMap<Side, BigDecimal>(Side.class);
        int missingOi = 0, missingVolume = 0;
        for (var observation : options.values()) {
            var binding = observation.instrument();
            var quote = (Quote) observation.body();
            var result = valuation.calculate(new ShardHistory(List.of(observation)), binding.canonicalId(),
                    new ShardHistory(spot == null ? List.of() : List.of(spot)), cut.underlying(), BLACK_SCHOLES_MERTON,
                    cut.marketCut(), cut.knowledgeCut(), cut.carry().terms(cut, binding), POLICY, null);
            if (result.calibrations().containsKey(MID)) priceResults.add(result);
            if (quote.openInterest() == null) missingOi++;
            else oi.merge(binding.side(), BigDecimal.valueOf(quote.openInterest()), BigDecimal::add);
            if (quote.totalVolume() == null) missingVolume++;
            var premiums = result.calibrations().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                    .map(cell -> {
                        var calibrated = cell.getValue();
                        var iv = calibrated.inversion();
                        var value = calibrated.marketCalibratedReprice();
                        return new Premium(cell.getKey().name(), decimal(calibrated.observedPremium()),
                                iv.impliedVolatility(), iv.status().name(), iv.finalPriceResidual(),
                                iv.halfTickVolatilityUncertainty(), iv.marketPolicy(), value == null ? null : value.greeks());
                    }).toList();
            legs.add(new Leg(binding.canonicalId(), decimal(binding.strike()), binding.side(), binding.specVersion(),
                    binding.lotSize(), decimal(binding.tickSize()), decimal(quote.lastPrice()),
                    observation.clocks().lastTradeAt(), count(quote.openInterest()), count(quote.totalVolume()),
                    result.inputQuality(), premiums, book(observation, cut), Input.of(observation),
                    changes(baselines.get(binding.canonicalId()), observation)));
        }
        var surface = new PointInTimeSurface().build(new PointInTimeSurface.Cut(cut.underlying(), cut.marketCut(),
                cut.knowledgeCut(), cut.generation(), cut.expiry(), BLACK_SCHOLES_MERTON, MID), priceResults, 1e-6);
        var futures = futures(active, spot);
        var missingRoutes = active.expected().stream().filter(route -> !active.captures().containsKey(route)).toList();
        var coverage = new Coverage(active.contracts().size(), legs.size(), (int) priceResults.stream()
                .filter(r -> r.calibrations().get(MID).inversion().isSuccess()).count(), missingRoutes.size(),
                missingOi, missingVolume, false, "CONFIGURED_MANIFEST");
        var ce = oi.get(Side.CE);
        var pe = oi.get(Side.PE);
        boolean compatibleRawOi = options.values().stream().map(o -> o.instrument().provider()).distinct().count() == 1;
        var spotPrice = spot == null ? null : ((Quote) spot.body()).lastPrice();
        var atm = spotPrice == null ? null : options.values().stream().map(o -> o.instrument().strike())
                .min(Comparator.comparing((BigDecimal k) -> k.subtract(spotPrice).abs()).thenComparing(BigDecimal::compareTo))
                .orElse(null);
        var points = attributionPoints(atm, priceResults);
        boolean forwardProgress = prior == null || cut.marketCut().isAfter(prior.marketCut())
                && !cut.knowledgeCut().isBefore(prior.knowledgeCut());
        var attributions = forwardProgress ? attributions(cut, prior, points) : List.<Attribution>of();
        var result = new Summary(cut.underlying(), cut.expiry(), cut.exchange(), cut.segment(), coverage, List.copyOf(legs),
                futures, parity(priceResults, cut), compatibleRawOi && pe != null && ce != null && ce.signum() > 0
                        ? decimal(pe.divide(ce, DECIMAL)) : null, compatibleRawOi ? decimal(pe) : null,
                compatibleRawOi ? decimal(ce) : null, "PROVIDER_RAW_MULTIPLIER_UNATTESTED",
                decimal(atm), surface.atm(), surface.flags(), spot == null ? null : Input.of(spot), missingRoutes,
                active.contracts().stream().filter(id -> !options.containsKey(id)).toList(),
                captures.stream().map(part -> new ShardPosition(part.route(), Long.toString(part.observedShardPrefix()))).toList(),
                exposures(cut, priceResults, active.contracts().size()), scenarios(cut, atm, priceResults),
                attributions, "PARTIAL");
        var reasons = new ArrayList<String>();
        reasons.add("SOURCE_PREFIX_UNATTESTED");
        if (!missingRoutes.isEmpty()) reasons.add("MISSING_SHARDS");
        if (spots.size() != 1) reasons.add("MISSING_OR_CONFLICTING_SPOT");
        if (options.size() != active.contracts().size()) reasons.add("MISSING_CONSTITUENTS");
        return new Calculation(envelope(active, now, "PARTIAL", List.copyOf(reasons), result),
                forwardProgress && !points.isEmpty() ? new Prior(cut.marketCut(), cut.knowledgeCut(), cut.generation(), points) : null);
    }

    static Envelope unavailable(ChainCutCoordinator.Pending active, Instant now) {
        return envelope(active, now, "UNKNOWN", List.of(active.conflict() ? "CONFLICTING_CAPTURE" : "UNAVAILABLE"), null);
    }

    private static Envelope envelope(ChainCutCoordinator.Pending active, Instant now, String completeness,
                                     List<String> reasons, Summary result) {
        var cut = active.cut();
        String key = "CHAIN_ANALYTICS/LIVE/" + cut.scope() + "/" + cut.marketCut() + "/" + cut.knowledgeCut();
        // Input lists are sorted by canonical identity or maturity. Runtime timestamps do not participate.
        String determinants = CONFIG + "|" + cut.id() + "|" + result + "|" + completeness + "|" + reasons;
        var revision = UUID.nameUUIDFromBytes(determinants.getBytes(StandardCharsets.UTF_8));
        var known = new ArrayList<Instant>();
        known.add(cut.carry().knownAt());
        if (result != null) {
            result.legs().forEach(leg -> {
                known.add(leg.input().knownAt());
                if (leg.changes() != null) known.add(leg.changes().baseline().knownAt());
            });
            result.futures().forEach(future -> known.add(future.input().knownAt()));
            result.attributions().forEach(attribution -> {
                known.add(attribution.startingOption().knownAt());
                known.add(attribution.startingContext().knownAt());
            });
            if (result.spotContext() != null) known.add(result.spotContext().knownAt());
        }
        if (cut.quantityEvidence() != null) known.add(cut.quantityEvidence().knownAt());
        return new Envelope(2, "CHAIN_ANALYTICS", revision, key, revision, "SHADOW", cut.marketCut(), cut.marketCut(),
                cut.knowledgeCut(), known.stream().max(Instant::compareTo).orElse(null), now, null, "LIVE",
                BlackScholesFormula.VERSION, CONFIG, cut.generation(), cut.epoch(), completeness, reasons, false, result);
    }

    private static List<AttributionPoint> attributionPoints(BigDecimal atm, List<AlignedOptionValuation.Result> results) {
        if (atm == null) return List.of();
        return results.stream().filter(result -> atm.compareTo(result.option().instrument().strike()) == 0)
                .filter(result -> result.calibrations().get(MID).inversion().isSuccess())
                .map(result -> {
                    var cell = result.calibrations().get(MID);
                    var binding = result.option().instrument();
                    return new AttributionPoint(binding.canonicalId(), binding.specVersion(), result.input(),
                            cell.inversion().impliedVolatility(), decimal(cell.observedPremium()),
                            Input.of(result.option()), Input.of(result.context()));
                }).toList();
    }

    private static List<Attribution> attributions(ChainCut cut, Prior prior, List<AttributionPoint> points) {
        if (prior == null || !prior.referenceGeneration().equals(cut.generation())
                || Duration.between(prior.marketCut(), cut.marketCut()).compareTo(Duration.ofMinutes(5)) > 0) return List.of();
        var results = new ArrayList<Attribution>();
        for (var end : points) {
            var start = prior.points().stream().filter(point -> point.contract().equals(end.contract())
                    && point.specVersion().equals(end.specVersion())).findFirst().orElse(null);
            if (start == null) continue;
            var change = PremiumAttribution.change(start.input(), start.volatility(), end.input(), end.volatility());
            double observed = new BigDecimal(end.marketPremiumInrPerUnit())
                    .subtract(new BigDecimal(start.marketPremiumInrPerUnit())).doubleValue();
            results.add(new Attribution(end.contract(), prior.marketCut(), prior.knowledgeCut(),
                    start.option(), start.context(), change, observed, observed - change.exactModelChange(),
                    "MARKET_CALIBRATED_BOTH_ENDPOINTS"));
        }
        return List.copyOf(results);
    }

    private static Changes changes(CanonicalObservation prior, CanonicalObservation current) {
        if (prior == null) return null;
        var before = (Quote) prior.body();
        var after = (Quote) current.body();
        Long oi = after.openInterest() == null || before.openInterest() == null ? null
                : after.openInterest() - before.openInterest();
        Long volume = after.totalVolume() == null || before.totalVolume() == null ? null
                : after.totalVolume() - before.totalVolume();
        String status = volume == null ? "MISSING" : volume < 0 ? "RESET_OR_REVISED" : "OBSERVED_DIFFERENCE";
        return new Changes(count(oi), volume == null || volume < 0 ? null : count(volume), status,
                Duration.between(prior.clocks().marketAt(), current.clocks().marketAt()).toMillis(), Input.of(prior));
    }

    private static List<ScenarioSet> scenarios(ChainCut cut, BigDecimal atm,
                                               List<AlignedOptionValuation.Result> results) {
        if (atm == null || cut.scenarios().isEmpty()) return List.of();
        var scenarios = new ArrayList<ScenarioSet>();
        for (var result : results) {
            if (atm.compareTo(result.option().instrument().strike()) != 0
                    || !result.calibrations().get(MID).inversion().isSuccess()) continue;
            try {
                scenarios.add(new ScenarioSet(result.option().instrument().canonicalId(), "ASSUMPTION_SCENARIO",
                        PremiumAttribution.scenarios(new PremiumAttribution.State(result, MID), cut.scenarios())));
            } catch (IllegalArgumentException | ArithmeticException invalidShock) {
                scenarios.add(new ScenarioSet(result.option().instrument().canonicalId(), "UNAVAILABLE", List.of()));
            }
        }
        return List.copyOf(scenarios);
    }

    private static List<Exposure> exposures(ChainCut cut, List<AlignedOptionValuation.Result> results, int expected) {
        var units = cut.quantityEvidence();
        if (units == null) return List.of();
        var all = new ArrayList<Exposure>();
        for (Side side : Side.values()) {
            BigDecimal delta = BigDecimal.ZERO, gamma = BigDecimal.ZERO, vega = BigDecimal.ZERO, theta = BigDecimal.ZERO;
            int eligible = 0;
            for (var result : results) {
                var observation = result.option();
                if (observation.instrument().side() != side) continue;
                Integer multiplier = units.verifiedMultiplier(observation.instrument());
                Long openInterest = ((Quote) observation.body()).openInterest();
                var value = result.calibrations().get(MID).marketCalibratedReprice();
                if (multiplier == null || openInterest == null || value == null || value.greeks() == null) continue;
                var quantity = BigDecimal.valueOf(openInterest).multiply(BigDecimal.valueOf(multiplier));
                var g = value.greeks();
                delta = delta.add(quantity.multiply(BigDecimal.valueOf(Math.abs(g.delta()))));
                gamma = gamma.add(quantity.multiply(BigDecimal.valueOf(g.gamma())));
                vega = vega.add(quantity.multiply(BigDecimal.valueOf(g.vegaPerPoint())));
                theta = theta.add(quantity.multiply(BigDecimal.valueOf(g.theta())));
                eligible++;
            }
            if (eligible > 0) all.add(new Exposure(side, eligible, expected, "SPOT", "UNSIGNED_OI_TIMES_GREEK",
                    units.reference(), delta, gamma, vega, theta));
        }
        return List.copyOf(all);
    }

    private List<Future> futures(ChainCutCoordinator.Pending active, CanonicalObservation spot) {
        if (spot == null) return List.of();
        var spotPrice = ((Quote) spot.body()).lastPrice();
        var cut = active.cut();
        var byExpiry = new TreeMap<Instant, List<CanonicalObservation>>();
        for (var part : active.captures().values()) {
            for (var observation : part.futures()) {
                var traded = observation.clocks().lastTradeAt();
                if (traded == null || traded.isAfter(observation.clocks().marketAt())
                        || Duration.between(traded, cut.marketCut()).compareTo(FRESH) > 0
                        || Duration.between(traded, spot.clocks().marketAt()).abs().compareTo(SKEW) > 0
                        || observation.quality().effectiveExpiry() == null) continue;
                var peers = byExpiry.computeIfAbsent(observation.quality().effectiveExpiry(), ignored -> new ArrayList<>());
                if (!peers.contains(observation)) peers.add(observation);
            }
        }
        var output = new ArrayList<Future>();
        BigDecimal prior = null;
        for (var maturity : byExpiry.entrySet()) {
            if (maturity.getValue().size() != 1) continue;
            var obs = maturity.getValue().getFirst();
            var future = ((Quote) obs.body()).lastPrice();
            var basis = future.subtract(spotPrice);
            var remaining = Duration.between(cut.marketCut(), maturity.getKey());
            if (remaining.isNegative() || remaining.isZero()) continue;
            double years = (remaining.getSeconds() + remaining.getNano() * 1e-9) / 31_536_000;
            double theoretical = spotPrice.doubleValue() * Math.exp((cut.carry().rate() - cut.carry().yield()) * years);
            output.add(new Future(obs.instrument().canonicalId(), maturity.getKey(), decimal(future), decimal(spotPrice),
                    decimal(basis), decimal(basis.divide(spotPrice, DECIMAL)),
                    remaining.compareTo(Duration.ofMinutes(5)) < 0 ? null : carry.calculate(spotPrice, future, years),
                    Double.isFinite(theoretical) && theoretical > 0 ? theoretical : null,
                    prior == null ? null : decimal(future.subtract(prior)), Input.of(obs)));
            prior = future;
        }
        return List.copyOf(output);
    }

    private static List<ParityForwardCalculator.Band> parity(List<AlignedOptionValuation.Result> results, ChainCut cut) {
        var pairs = new TreeMap<BigDecimal, List<AlignedOptionValuation.Result>>();
        results.forEach(result -> pairs.computeIfAbsent(result.option().instrument().strike(),
                ignored -> new ArrayList<>()).add(result));
        var bands = new ArrayList<ParityForwardCalculator.Band>();
        for (var pair : pairs.values()) {
            if (pair.size() != 2 || pair.getFirst().input().call() == pair.getLast().input().call()) continue;
            var call = pair.getFirst().input().call() ? pair.getFirst() : pair.getLast();
            var put = pair.getFirst().input().call() ? pair.getLast() : pair.getFirst();
            var band = ParityForwardCalculator.calculate(call, put, cut.knowledgeCut(), SKEW);
            if (band != null) bands.add(band);
        }
        return List.copyOf(bands);
    }

    private Book book(CanonicalObservation observation, ChainCut cut) {
        var depth = ((Quote) observation.body()).marketDepth();
        long age = Duration.between(observation.clocks().marketAt(), cut.marketCut()).toMillis();
        if (depth == null) return unavailableBook("MISSING_DEPTH", age);
        var bids = side(depth.bids(), Comparator.reverseOrder());
        var asks = side(depth.asks(), Comparator.naturalOrder());
        if (bids == null || asks == null) return unavailableBook("CONFLICTING_LEVELS", age);
        var bid = bids.isEmpty() ? null : bids.firstEntry().getValue();
        var ask = asks.isEmpty() ? null : asks.firstEntry().getValue();
        long totalBid = bids.values().stream().mapToLong(Level::quantity).sum();
        long totalAsk = asks.values().stream().mapToLong(Level::quantity).sum();
        boolean twoSided = bid != null && ask != null;
        BigDecimal spread = twoSided ? ask.price().subtract(bid.price()) : null;
        boolean valid = twoSided && spread.signum() >= 0;
        BigDecimal mid = valid ? bid.price().add(ask.price()).divide(BigDecimal.valueOf(2)) : null;
        var tick = observation.instrument().tickSize();
        return new Book(!twoSided ? "ONE_OR_BOTH_SIDES_MISSING" : !valid ? "CROSSED"
                : spread.signum() == 0 ? "LOCKED" : "TWO_SIDED",
                bid == null ? null : decimal(bid.price()), ask == null ? null : decimal(ask.price()), decimal(mid),
                valid ? decimal(spread) : null, valid ? decimal(spread.divide(mid, DECIMAL)) : null,
                valid && tick != null ? decimal(spread.divide(tick, DECIMAL)) : null,
                bids.isEmpty() ? null : Long.toString(totalBid), asks.isEmpty() ? null : Long.toString(totalAsk),
                bids.size(), asks.size(), valid ? imbalance.calculateFromIntegers(bid.quantity(), ask.quantity()) : null,
                valid ? imbalance.calculateFromQuantities(totalBid, totalAsk) : null,
                valid ? decimal(microprice.calculate(bid.price(), bid.quantity(), ask.price(), ask.quantity(), mid).microprice()) : null,
                age);
    }

    private static TreeMap<BigDecimal, Level> side(List<Level> levels, Comparator<BigDecimal> order) {
        if (levels.size() > 10) return null;
        var values = new TreeMap<BigDecimal, Level>(order);
        for (Level level : levels) {
            if (level.price().signum() <= 0 || level.quantity() <= 0) continue;
            if (values.putIfAbsent(level.price(), level) != null) return null;
        }
        return values;
    }

    private static Book unavailableBook(String status, long age) {
        return new Book(status, null, null, null, null, null, null, null, null, 0, 0, null, null, null, age);
    }

    private static String decimal(BigDecimal value) { return value == null ? null : value.toPlainString(); }
    private static String count(Long value) { return value == null ? null : value.toString(); }
}
