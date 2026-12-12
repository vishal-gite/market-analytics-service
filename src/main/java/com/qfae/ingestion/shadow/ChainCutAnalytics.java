package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.pricing.model.PricingModelType.BLACK_SCHOLES_MERTON;
import static com.qfae.pricing.service.AlignedOptionValuation.PremiumSource.MID;

import com.qfae.futures.basis.ImpliedCarryCalculator;
import com.qfae.futures.basis.ParityForwardCalculator;
import com.qfae.liquidity.depth.DepthImbalanceCalculator;
import com.qfae.liquidity.depth.MicropriceCalculator;
import com.qfae.optionchain.maxpain.SettlementPayoffCalculator;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.PremiumAttribution;
import com.qfae.volatility.implied.PointInTimeSurface;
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
    private final String config;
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
        this(valuation, LiveIvHistory.DEFAULT);
    }

    ChainCutAnalytics(AlignedOptionValuation valuation, LiveIvHistory.Policy historyPolicy) {
        this.valuation = valuation;
        this.config = CutIdentity.hash("chain-live-shadow-v3", POLICY, valuation.numericalPolicy(),
                FRESH, SKEW, "configured-membership", historyPolicy);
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
                   com.qfae.pricing.iv.ImpliedVolatilityResult.MarketPolicy marketPolicy,
                   BlackScholesFormula.Greeks rawGreeksPerUnit) {}
    record Book(String status, String bidInrPerUnit, String askInrPerUnit, String midInrPerUnit,
                String spreadInrPerUnit, String relativeSpread, String spreadTicks,
                String bidVisibleQuantity, String askVisibleQuantity, int bidLevels, int askLevels,
                Double topImbalance, Double visibleImbalance, String micropriceInrPerUnit, long ageMillis) {}
    record Changes(String rawOiChange, String rawVolumeDelta, String volumeStatus, long intervalMillis, Input baseline) {}
    record Leg(UUID contract, String strikeInr, Side side, String specVersion, Integer lotSize, String tickSize,
               String lastTradedInrPerUnit, Instant lastTradedAt, String rawOpenInterest, String rawCumulativeVolume,
               Reason valuationQuality, List<Premium> premiums, Book book, Input input, Changes changes) {}
    record PriorBasis(UUID contract, Instant maturity, String contractVersion, String basisInrPerUnit, Instant tradedAt, Input input) {}
    record BasisChange(String changeInrPerUnit, String velocityInrPerUnitPerSecond, Instant baselineCut, Instant baselineTradeAt,
                       Input baselineFuture, Input baselineSpot) {}
    record Future(UUID contract, Instant maturity, Instant tradedAt, String futuresInrPerUnit, String spotInrPerUnit, String basisInrPerUnit,
                  String relativeBasis, Double annualizedLogCarry, Double theoreticalForwardInrPerUnit,
                  String spreadFromPriorMaturityInrPerUnit, Input input, String contractVersion, BasisChange basisChange) {}
    record Coverage(int expected, int observed, int eligible, int missingShards, int unknownOpenInterest,
                    int unknownVolume, boolean sourcePrefixVerified, String cohortScope) {}
    record Exposure(Side side, int eligible, int expected, String coordinate, String rule, String unitReference,
                    BigDecimal grossAbsoluteDelta, BigDecimal grossGamma, BigDecimal grossVegaPerPoint,
                    BigDecimal grossThetaPerYear) {}
    record ScenarioSet(UUID contract, String origin, List<PremiumAttribution.Scenario> results) {}
    record AttributionPoint(UUID contract, String specVersion, BlackScholesFormula.Input input, double volatility,
                            String marketPremiumInrPerUnit, Input option, Input context) {}
    record Prior(Instant marketCut, Instant knowledgeCut, String referenceGeneration, List<AttributionPoint> points,
                 Input spot, List<PriorBasis> basis, UUID eventId, ChainCut.Carry carry) {
        Prior(Instant marketCut, Instant knowledgeCut, String referenceGeneration, List<AttributionPoint> points,
              Input spot, List<PriorBasis> basis) {
            this(marketCut, knowledgeCut, referenceGeneration, points, spot, basis, null, null);
        }
    }
    record Attribution(UUID contract, Instant startingMarketCut, Instant startingKnowledgeCut, Input startingOption,
                       Input startingContext, PremiumAttribution.Change change, double observedPremiumChange,
                       double marketResidual, String origin, UUID baselineChainEventId,
                       ChainCut.Carry baselineCarry, AttributionPoint baselineValuation, AttributionPoint currentValuation) {}
    record Calculation(Envelope event, Prior next, List<com.qfae.volatility.implied.PointInTimeIvHistory.Sample> midSamples) {
        Calculation(Envelope event, Prior next) { this(event, next, List.of()); }
    }
    record ShardPosition(String route, String observedShardPrefix) {}
    record Summary(UUID underlying, Instant expiry, String exchange, String segment, Coverage coverage,
                   List<Leg> legs, List<Future> futures, List<ParityForwardCalculator.Band> parity,
                   String observedOiPcr, String putRawOi, String callRawOi, String quantityQuality,
                   String atmSpotStrikeInr, PointInTimeSurface.Value localAtm, List<PointInTimeSurface.Flag> surfaceFlags,
                   Input spotContext, List<String> missingRoutes, List<UUID> missingContracts,
                   List<ShardPosition> observedShardPositions, List<Exposure> grossExposures, List<ScenarioSet> scenarios,
                   List<Attribution> attributions, String surfaceCompleteness, CausalPrefix causalPrefix,
                   String comparableVolumePcr, SettlementPayoffCalculator.Minimum maxPain,
                   Double volatilityRiskReversal25, Double volatilityButterfly25) {}
    record Envelope(int schemaVersion, String eventType, UUID eventId, String logicalKey, UUID revisionId,
                    UUID supersedesEventId,
                    String authority, Instant eventAt, Instant cutoffAt, Instant knowledgeCut, Instant inputKnownAt,
                    Instant calculatedAt, Instant durablyAvailableAt, String timeMode, String formulaVersion,
                    String calculationConfigHash, String referenceSnapshotId, String topologyEpoch,
                    String completeness, List<String> reasons, boolean eligibleForPointInTime, Summary payload,
                    List<UUID> expectedContracts, ChainCut.Carry carryEvidence, ChainCut.RevisionAuthority revisionAuthority) {
        Envelope superseding(UUID earlier) {
            return new Envelope(schemaVersion, eventType, eventId, logicalKey, revisionId, earlier, authority, eventAt,
                    cutoffAt, knowledgeCut, inputKnownAt, calculatedAt, durablyAvailableAt, timeMode, formulaVersion,
                    calculationConfigHash, referenceSnapshotId, topologyEpoch, completeness, reasons, eligibleForPointInTime,
                    payload, expectedContracts, carryEvidence, revisionAuthority);
        }
    }

    String policyId() { return config; }

    Calculation calculate(ChainCutCoordinator.Pending active, Instant now, Prior prior, String outputTopic) {
        var cut = active.cut();
        if (!cut.carry().appliesAt(cut.marketCut(), cut.knowledgeCut())) {
            return new Calculation(envelope(active, now, "UNKNOWN", List.of("REFERENCE_EXPIRED"), null, outputTopic), null);
        }
        if (active.conflict()) return new Calculation(unavailable(active, now, outputTopic), null);
        var captures = active.captures().values();
        var spots = captures.stream().map(ChainCut.Capture::spot).filter(Objects::nonNull).distinct().toList();
        var spot = spots.size() == 1 ? spots.getFirst() : null;
        var options = new TreeMap<UUID, CanonicalObservation>();
        var baselines = new java.util.HashMap<UUID, CanonicalObservation>();
        for (var part : captures) {
            for (var quote : part.options()) {
                if (options.putIfAbsent(quote.instrument().canonicalId(), quote) != null) {
                    return new Calculation(unavailable(active, now, outputTopic), null);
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
        boolean forwardProgress = prior == null || cut.marketCut().isAfter(prior.marketCut())
                && !cut.knowledgeCut().isBefore(prior.knowledgeCut());
        var futures = futures(active, spot, forwardProgress ? prior : null);
        var missingRoutes = active.expected().stream().filter(route -> !active.captures().containsKey(route)).toList();
        var prefix = active.retainedPrefix() == null ? cut.prefix() : active.retainedPrefix();
        boolean fenced = prefix != null && missingRoutes.isEmpty()
                && captures.stream().allMatch(part -> part.spot() != null && prefix.covers(part.spot())
                    && part.options().stream().allMatch(prefix::covers)
                    && part.baselines().stream().allMatch(prefix::covers)
                    && part.futures().stream().allMatch(prefix::covers));
        var coverage = new Coverage(active.contracts().size(), legs.size(), (int) priceResults.stream()
                .filter(r -> r.calibrations().get(MID).inversion().isSuccess()).count(), missingRoutes.size(),
                missingOi, missingVolume, fenced, "CONFIGURED_MANIFEST");
        var ce = oi.get(Side.CE);
        var pe = oi.get(Side.PE);
        boolean compatibleRawOi = options.values().stream().map(o -> o.instrument().provider()).distinct().count() == 1;
        var spotPrice = spot == null ? null : ((Quote) spot.body()).lastPrice();
        var atm = spotPrice == null ? null : options.values().stream().map(o -> o.instrument().strike())
                .min(Comparator.comparing((BigDecimal k) -> k.subtract(spotPrice).abs()).thenComparing(BigDecimal::compareTo))
                .orElse(null);
        var points = attributionPoints(atm, priceResults);
        var attributions = forwardProgress ? attributions(cut, prior, points) : List.<Attribution>of();
        var result = new Summary(cut.underlying(), cut.expiry(), cut.exchange(), cut.segment(), coverage, List.copyOf(legs),
                futures, parity(priceResults, cut), compatibleRawOi && pe != null && ce != null && ce.signum() > 0
                        ? decimal(pe.divide(ce, DECIMAL)) : null, compatibleRawOi ? decimal(pe) : null,
                compatibleRawOi ? decimal(ce) : null, "PROVIDER_RAW_MULTIPLIER_UNATTESTED",
                decimal(atm), surface.atm(), surface.flags(), spot == null ? null : Input.of(spot), missingRoutes,
                active.contracts().stream().filter(id -> !options.containsKey(id)).toList(),
                captures.stream().map(part -> new ShardPosition(part.route(), Long.toString(part.observedShardPrefix()))).toList(),
                exposures(cut, priceResults, active.expectedCalls(), active.contracts().size() - active.expectedCalls()),
                scenarios(cut, atm, priceResults), attributions, "PARTIAL", fenced ? prefix : null,
                comparableVolumePcr(legs, active.contracts().size()), maxPain(cut, options, fenced, spotPrice, active.contracts().size()),
                surface.riskReversal25(), surface.butterfly25());
        var reasons = new ArrayList<String>();
        if (!fenced) reasons.add("SOURCE_PREFIX_UNATTESTED");
        if (!missingRoutes.isEmpty()) reasons.add("MISSING_SHARDS");
        if (spots.size() != 1) reasons.add("MISSING_OR_CONFLICTING_SPOT");
        if (options.size() != active.contracts().size()) reasons.add("MISSING_CONSTITUENTS");
        if (coverage.eligible() != coverage.expected()) reasons.add("MISSING_ELIGIBLE_MID_IV");
        if (missingOi != 0 || missingVolume != 0) reasons.add("MISSING_QUANTITY_INPUTS");
        var priorBasis = futures.stream().map(value -> new PriorBasis(value.contract(), value.maturity(), value.contractVersion(),
                value.basisInrPerUnit(), value.tradedAt(), value.input())).toList();
        var event = envelope(active, now, reasons.isEmpty() ? "COMPLETE" : "PARTIAL", List.copyOf(reasons), result, outputTopic);
        var iv = event.eligibleForPointInTime() ? priceResults.stream().map(price ->
                new com.qfae.volatility.implied.PointInTimeIvHistory.Sample(
                        new com.qfae.volatility.implied.PointInTimeIvHistory.Cohort(price.option().instrument().canonicalId(),
                                cut.underlying(), cut.expiry(), price.input().model(), MID, cut.generation(), price.formulaVersion()),
                        price.option().id(), CutIdentity.id("live-mid-valuation-v1", event.revisionId(), price.option().id()),
                        price.option().clocks().marketAt(), cut.marketCut(), cut.knowledgeCut(), price.input().strike(),
                        price.input().time(), price.calibrations().get(MID).inversion())).toList()
                : List.<com.qfae.volatility.implied.PointInTimeIvHistory.Sample>of();
        return new Calculation(event,
                (forwardProgress || cut.revisionAuthority() != null) && event.eligibleForPointInTime()
                        && (!points.isEmpty() || !priorBasis.isEmpty())
                        ? new Prior(cut.marketCut(), cut.knowledgeCut(), cut.generation(), points, Input.of(spot), priorBasis,
                                event.eventId(), cut.carry()) : null, iv);
    }

    Envelope unavailable(ChainCutCoordinator.Pending active, Instant now, String outputTopic) {
        return envelope(active, now, "UNKNOWN", List.of(active.conflict() ? "CONFLICTING_CAPTURE" : "UNAVAILABLE"), null, outputTopic);
    }

    Envelope withdrawn(ChainCutCoordinator.Pending active, List<UUID> members, Instant now, String reason, String outputTopic) {
        var compact = new ChainCutCoordinator.Pending(active.cut(), List.of(), members, new TreeMap<>(), false, 0);
        return envelope(compact, now, "UNKNOWN", List.of("AUTHORITATIVE_INVALIDATION", reason), null, outputTopic);
    }

    private Envelope envelope(ChainCutCoordinator.Pending active, Instant now, String completeness,
                                     List<String> reasons, Summary result, String outputTopic) {
        var cut = active.cut();
        String key = "CHAIN_ANALYTICS/LIVE/" + cut.scope() + "/" + cut.marketCut() + "/" + cut.knowledgeCut();
        // Input lists are sorted by canonical identity or maturity. Runtime timestamps do not participate.
        var members = active.contracts().stream().distinct().sorted().toList();
        var revision = CutIdentity.id("chain-revision-membership-v1",
                CutIdentity.revision(key, config, cut, result, completeness, reasons), members);
        var eventId = CutIdentity.id("chain-shadow-event-v2", outputTopic, cut.epoch(), revision);
        var known = new ArrayList<Instant>();
        known.add(cut.carry().knownAt());
        if (cut.revisionAuthority() != null) known.add(cut.revisionAuthority().knownAt());
        if (result != null) {
            result.legs().forEach(leg -> {
                known.add(leg.input().knownAt());
                if (leg.changes() != null) known.add(leg.changes().baseline().knownAt());
            });
            result.futures().forEach(future -> {
                known.add(future.input().knownAt());
                if (future.basisChange() != null) {
                    known.add(future.basisChange().baselineFuture().knownAt());
                    known.add(future.basisChange().baselineSpot().knownAt());
                }
            });
            result.attributions().forEach(attribution -> {
                known.add(attribution.startingOption().knownAt());
                known.add(attribution.startingContext().knownAt());
            });
            if (result.spotContext() != null) known.add(result.spotContext().knownAt());
        }
        if (cut.quantityEvidence() != null) known.add(cut.quantityEvidence().knownAt());
        return new Envelope(2, "CHAIN_ANALYTICS", eventId, key, revision, null, "SHADOW", cut.marketCut(), cut.marketCut(),
                cut.knowledgeCut(), known.stream().max(Instant::compareTo).orElse(null), now, null, "LIVE",
                BlackScholesFormula.VERSION, config, cut.generation(), cut.epoch(), completeness, reasons,
                "COMPLETE".equals(completeness), result, members, cut.carry(), cut.revisionAuthority());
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
        if (prior == null || prior.eventId() == null || !prior.referenceGeneration().equals(cut.generation())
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
                    "MARKET_CALIBRATED_BOTH_ENDPOINTS", prior.eventId(), prior.carry(), start, end));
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

    private static String comparableVolumePcr(List<Leg> legs, int expected) {
        if (legs.isEmpty() || legs.size() != expected) return null;
        var first = legs.getFirst();
        if (first.changes() == null) return null;
        BigDecimal ce = BigDecimal.ZERO, pe = BigDecimal.ZERO;
        for (var leg : legs) {
            var change = leg.changes();
            if (change == null || change.rawVolumeDelta() == null
                    || !first.input().provider().equals(leg.input().provider())
                    || !first.specVersion().equals(leg.specVersion())
                    || !first.input().eventAt().equals(leg.input().eventAt())
                    || !first.changes().baseline().eventAt().equals(change.baseline().eventAt())) return null;
            BigDecimal quantity = new BigDecimal(change.rawVolumeDelta());
            if (leg.side() == Side.CE) ce = ce.add(quantity);
            else pe = pe.add(quantity);
        }
        return ce.signum() > 0 ? decimal(pe.divide(ce, DECIMAL)) : null;
    }

    private static SettlementPayoffCalculator.Minimum maxPain(ChainCut cut,
            java.util.Map<UUID, CanonicalObservation> options, boolean fenced, BigDecimal spot, int expected) {
        var unit = cut.quantityEvidence();
        if (!fenced || unit == null || spot == null || options.size() != expected) return null;
        var strikes = new TreeMap<BigDecimal, EnumMap<Side, BigDecimal>>();
        boolean nonzero = false;
        for (var observation : options.values()) {
            var binding = observation.instrument();
            Integer multiplier = unit.verifiedMultiplier(binding);
            Long oi = ((Quote) observation.body()).openInterest();
            if (multiplier == null || oi == null) return null;
            nonzero |= oi > 0;
            strikes.computeIfAbsent(binding.strike(), ignored -> new EnumMap<>(Side.class)).merge(binding.side(),
                    BigDecimal.valueOf(oi).multiply(BigDecimal.valueOf(multiplier)), BigDecimal::add);
        }
        if (!nonzero || strikes.size() < 3) return null;
        var nodes = strikes.entrySet().stream().map(entry -> new SettlementPayoffCalculator.GrossStrike(entry.getKey(),
                entry.getValue().getOrDefault(Side.CE, BigDecimal.ZERO),
                entry.getValue().getOrDefault(Side.PE, BigDecimal.ZERO))).toList();
        return SettlementPayoffCalculator.minimum(nodes, spot);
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

    private static List<Exposure> exposures(ChainCut cut, List<AlignedOptionValuation.Result> results, int expectedCalls, int expectedPuts) {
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
            if (eligible > 0) all.add(new Exposure(side, eligible, side == Side.CE ? expectedCalls : expectedPuts,
                    "SPOT", "UNSIGNED_OI_TIMES_GREEK",
                    units.reference(), delta, gamma, vega, theta));
        }
        return List.copyOf(all);
    }

    private List<Future> futures(ChainCutCoordinator.Pending active, CanonicalObservation spot, Prior baseline) {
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
        Future prior = null;
        for (var maturity : byExpiry.entrySet()) {
            if (maturity.getValue().size() != 1) continue;
            var obs = maturity.getValue().getFirst();
            var tradedAt = obs.clocks().lastTradeAt();
            var future = ((Quote) obs.body()).lastPrice();
            var basis = future.subtract(spotPrice);
            var remaining = Duration.between(cut.marketCut(), maturity.getKey());
            if (remaining.isNegative() || remaining.isZero()) continue;
            double years = (remaining.getSeconds() + remaining.getNano() * 1e-9) / 31_536_000;
            double theoretical = spotPrice.doubleValue() * Math.exp((cut.carry().rate() - cut.carry().yield()) * years);
            var basisPoint = new PriorBasis(obs.instrument().canonicalId(), maturity.getKey(), obs.instrument().specVersion(),
                    decimal(basis), tradedAt, Input.of(obs));
            output.add(new Future(obs.instrument().canonicalId(), maturity.getKey(), tradedAt, decimal(future), decimal(spotPrice),
                    decimal(basis), decimal(basis.divide(spotPrice, DECIMAL)),
                    remaining.compareTo(Duration.ofMinutes(5)) < 0 ? null : carry.calculate(spotPrice, future, years),
                    Double.isFinite(theoretical) && theoretical > 0 ? theoretical : null,
                    prior == null || Duration.between(prior.tradedAt(), tradedAt).abs().compareTo(SKEW) > 0
                            ? null : decimal(future.subtract(new BigDecimal(prior.futuresInrPerUnit()))), basisPoint.input(),
                    basisPoint.contractVersion(), basisChange(cut, baseline, Input.of(spot), basisPoint)));
            prior = output.getLast();
        }
        return List.copyOf(output);
    }

    static BasisChange basisChange(ChainCut cut, Prior baseline, Input spot, PriorBasis future) {
        if (baseline == null || baseline.spot() == null || baseline.basis() == null
                || !cut.generation().equals(baseline.referenceGeneration())
                || !cut.marketCut().isAfter(baseline.marketCut()) || cut.knowledgeCut().isBefore(baseline.knowledgeCut())
                || !spot.instrumentId().equals(baseline.spot().instrumentId())
                || !spot.provider().equals(baseline.spot().provider()) || spot.eventAt().isBefore(baseline.spot().eventAt())) return null;
        var elapsed = Duration.between(baseline.marketCut(), cut.marketCut());
        var seconds = BigDecimal.valueOf(elapsed.getSeconds()).add(BigDecimal.valueOf(elapsed.getNano(), 9));
        for (var old : baseline.basis()) {
            if (!future.contract().equals(old.contract()) || !future.contractVersion().equals(old.contractVersion())
                    || !future.maturity().equals(old.maturity()) || !future.input().provider().equals(old.input().provider())
                    || future.tradedAt().isBefore(old.tradedAt())) continue;
            var change = new BigDecimal(future.basisInrPerUnit()).subtract(new BigDecimal(old.basisInrPerUnit()));
            return new BasisChange(decimal(change), decimal(change.divide(seconds, DECIMAL)), baseline.marketCut(),
                    old.tradedAt(), old.input(), baseline.spot());
        }
        return null;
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
