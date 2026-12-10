package com.qfae.liquidity.service;

import com.qfae.instrument.model.AnalyticsInstrument;
import com.qfae.instrument.resolver.AnalyticsInstrumentResolver.InstrumentResolutionResult;
import com.qfae.instrument.service.InstrumentRegistryService;
import com.qfae.liquidity.depth.AggregateDepthCalculator;
import com.qfae.liquidity.depth.AggregateDepthCalculator.AggregatedDepthSummary;
import com.qfae.liquidity.depth.DepthImbalanceCalculator;
import com.qfae.liquidity.depth.MicropriceCalculator;
import com.qfae.liquidity.depth.MicropriceCalculator.MicropriceCalculation;
import com.qfae.liquidity.depth.WeightedDepthCalculator;
import com.qfae.liquidity.depth.WeightedDepthCalculator.WeightedDepthResult;
import com.qfae.liquidity.freshness.QuoteStalenessCalculator;
import com.qfae.liquidity.model.DepthMetrics;
import com.qfae.liquidity.model.LiquidityQuality;
import com.qfae.liquidity.model.LiquiditySnapshot;
import com.qfae.liquidity.model.SpreadMetrics;
import com.qfae.liquidity.spread.BidAskSpreadCalculator;
import com.qfae.liquidity.spread.BidAskSpreadCalculator.RawSpreadEvaluation;
import com.qfae.liquidity.spread.MidPriceCalculator;
import com.qfae.liquidity.spread.RelativeSpreadCalculator;
import com.qfae.liquidity.spread.RelativeSpreadCalculator.RelativeSpreadValues;
import com.qfae.marketstate.model.InstrumentQuoteState;
import com.qfae.marketstate.service.MarketStateService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Primary application service facade for Module 10 (Liquidity Analytics Engine).
 * Coordinates Spread, 5-Level Depth, Imbalance, Weighted Depth, Microprice, and Quote Quality calculations.
 */
@Service
public class LiquidityAnalyticsService {

    private record RollingSpreadStats(
            BigDecimal spreadChangeFromPrior,
            Double rollingMean,
            Double rollingStdDev
    ) {}

    private final InstrumentRegistryService instrumentRegistryService;
    private final MarketStateService marketStateService;
    private final MidPriceCalculator midPriceCalculator;
    private final BidAskSpreadCalculator bidAskSpreadCalculator;
    private final RelativeSpreadCalculator relativeSpreadCalculator;
    private final AggregateDepthCalculator aggregateDepthCalculator;
    private final DepthImbalanceCalculator depthImbalanceCalculator;
    private final WeightedDepthCalculator weightedDepthCalculator;
    private final MicropriceCalculator micropriceCalculator;
    private final QuoteStalenessCalculator quoteStalenessCalculator;
    private final int rollingStabilityWindowSize;

    private final ConcurrentHashMap<Long, LiquiditySnapshot> latestSnapshotsByToken = new ConcurrentHashMap<>(4096);
    private final ConcurrentHashMap<Long, Deque<BigDecimal>> spreadHistoryByToken = new ConcurrentHashMap<>(4096);

    public LiquidityAnalyticsService(
            InstrumentRegistryService instrumentRegistryService,
            MarketStateService marketStateService,
            MidPriceCalculator midPriceCalculator,
            BidAskSpreadCalculator bidAskSpreadCalculator,
            RelativeSpreadCalculator relativeSpreadCalculator,
            AggregateDepthCalculator aggregateDepthCalculator,
            DepthImbalanceCalculator depthImbalanceCalculator,
            WeightedDepthCalculator weightedDepthCalculator,
            MicropriceCalculator micropriceCalculator,
            QuoteStalenessCalculator quoteStalenessCalculator,
            @Value("${qfae.liquidity.rolling-stability-window:30}") int rollingStabilityWindowSize
    ) {
        this.instrumentRegistryService = instrumentRegistryService;
        this.marketStateService = marketStateService;
        this.midPriceCalculator = midPriceCalculator;
        this.bidAskSpreadCalculator = bidAskSpreadCalculator;
        this.relativeSpreadCalculator = relativeSpreadCalculator;
        this.aggregateDepthCalculator = aggregateDepthCalculator;
        this.depthImbalanceCalculator = depthImbalanceCalculator;
        this.weightedDepthCalculator = weightedDepthCalculator;
        this.micropriceCalculator = micropriceCalculator;
        this.quoteStalenessCalculator = quoteStalenessCalculator;
        this.rollingStabilityWindowSize = Math.max(5, rollingStabilityWindowSize);
    }

    /**
     * Computes a fresh LiquiditySnapshot for the given instrumentToken using the latest state in MarketStateService.
     */
    public Optional<LiquiditySnapshot> computeLiquidityForToken(long instrumentToken, Instant evaluationTime) {
        InstrumentResolutionResult resolution = instrumentRegistryService.resolveLiveTickInstrument(instrumentToken);
        if (!resolution.isResolved()) {
            return Optional.empty();
        }
        Optional<InstrumentQuoteState> quoteOpt = marketStateService.getQuoteStateByToken(instrumentToken);
        if (quoteOpt.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(computeLiquiditySnapshot(resolution.instrument(), quoteOpt.get(), evaluationTime));
    }

    /**
     * Computes a complete LiquiditySnapshot directly from resolved AnalyticsInstrument metadata and InstrumentQuoteState.
     */
    public LiquiditySnapshot computeLiquiditySnapshot(
            AnalyticsInstrument instrument,
            InstrumentQuoteState quoteState,
            Instant evaluationTime
    ) {
        Instant effectiveEvalTime = evaluationTime != null ? evaluationTime : Instant.now();

        // 1. Evaluate Quote & Order Book Quality (Section 12.6)
        LiquidityQuality quality = quoteStalenessCalculator.evaluate(instrument, quoteState, effectiveEvalTime);

        if (quality.status() == LiquidityQuality.LiquidityQualityStatus.NOT_APPLICABLE_FOR_INDEX
                || quoteState == null
                || !quoteState.hasOrderBookDepth()) {
            SpreadMetrics emptySpread = SpreadMetrics.empty(quoteState != null ? quoteState.lastPrice() : null);
            DepthMetrics emptyDepth = DepthMetrics.empty(weightedDepthCalculator.getConfiguredWeights());
            LiquiditySnapshot partialSnapshot = buildSnapshotRecord(
                    instrument, quoteState, emptySpread, emptyDepth, quality, effectiveEvalTime
            );
            latestSnapshotsByToken.put(instrument.instrumentToken(), partialSnapshot);
            return partialSnapshot;
        }

        // 2. Summarize Top-1 and Top-5 Aggregate Depth
        AggregatedDepthSummary depthSummary = aggregateDepthCalculator.summarize(
                quoteState.bidLevels(),
                quoteState.askLevels()
        );

        BigDecimal bestBid = depthSummary.bestBidPrice();
        BigDecimal bestAsk = depthSummary.bestAskPrice();
        BigDecimal ltp = quoteState.lastPrice();

        // 3. Compute Mid-Price, Absolute Spread, Relative Spread % & Rolling Spread Stability
        BigDecimal midPrice = midPriceCalculator.calculateMidPrice(bestBid, bestAsk);
        RawSpreadEvaluation spreadEval = bidAskSpreadCalculator.evaluateSpread(
                bestBid, bestAsk, instrument.tickSize()
        );
        RelativeSpreadValues relSpread = relativeSpreadCalculator.calculate(
                spreadEval.absoluteSpread(), midPrice
        );
        BigDecimal ltpToMid = midPriceCalculator.calculateLtpToMidDeviation(ltp, midPrice);

        RollingSpreadStats stabilityStats = recordAndComputeSpreadStability(
                instrument.instrumentToken(),
                spreadEval.absoluteSpread()
        );

        SpreadMetrics spreadMetrics = new SpreadMetrics(
                bestBid,
                bestAsk,
                midPrice,
                ltp,
                spreadEval.absoluteSpread(),
                relSpread.relativeSpreadPercent(),
                relSpread.relativeSpreadBps(),
                spreadEval.spreadInTicks(),
                ltpToMid,
                stabilityStats.spreadChangeFromPrior(),
                stabilityStats.rollingMean(),
                stabilityStats.rollingStdDev()
        );

        // 4. Compute 5-Level Weighted Depth, Imbalances (Null on 0 denominator), and Microprice
        WeightedDepthResult weightedRes = weightedDepthCalculator.calculate(
                quoteState.bidLevels(),
                quoteState.askLevels()
        );

        Double bestLevelImbalance = depthImbalanceCalculator.calculateFromIntegers(
                depthSummary.bestBidQuantity(),
                depthSummary.bestAskQuantity()
        );
        Double fiveLevelImbalance = depthImbalanceCalculator.calculateFromQuantities(
                depthSummary.fiveLevelBidQuantity(),
                depthSummary.fiveLevelAskQuantity()
        );
        Double weightedImbalance = depthImbalanceCalculator.calculateFromWeightedDoubles(
                weightedRes.weightedBidDepth(),
                weightedRes.weightedAskDepth()
        );
        Double totalQueueImbalance = depthImbalanceCalculator.calculateFromIntegers(
                quoteState.totalBuyQuantity(),
                quoteState.totalSellQuantity()
        );

        MicropriceCalculation micropriceCalc = micropriceCalculator.calculate(
                bestBid,
                depthSummary.bestBidQuantity(),
                bestAsk,
                depthSummary.bestAskQuantity(),
                midPrice
        );

        DepthMetrics depthMetrics = new DepthMetrics(
                depthSummary.bestBidQuantity(),
                depthSummary.bestAskQuantity(),
                depthSummary.bestBidOrders(),
                depthSummary.bestAskOrders(),
                depthSummary.fiveLevelBidQuantity(),
                depthSummary.fiveLevelAskQuantity(),
                depthSummary.fiveLevelBidOrders(),
                depthSummary.fiveLevelAskOrders(),
                depthSummary.populatedBidLevels(),
                depthSummary.populatedAskLevels(),
                bestLevelImbalance,
                fiveLevelImbalance,
                weightedRes.weightedBidDepth(),
                weightedRes.weightedAskDepth(),
                weightedImbalance,
                weightedRes.appliedWeights(),
                micropriceCalc.microprice(),
                micropriceCalc.micropriceMinusMidPrice(),
                quoteState.totalBuyQuantity(),
                quoteState.totalSellQuantity(),
                totalQueueImbalance
        );

        LiquiditySnapshot snapshot = buildSnapshotRecord(
                instrument, quoteState, spreadMetrics, depthMetrics, quality, effectiveEvalTime
        );
        latestSnapshotsByToken.put(instrument.instrumentToken(), snapshot);
        return snapshot;
    }

    public Optional<LiquiditySnapshot> getLatestLiquiditySnapshot(long instrumentToken) {
        return Optional.ofNullable(latestSnapshotsByToken.get(instrumentToken));
    }

    private LiquiditySnapshot buildSnapshotRecord(
            AnalyticsInstrument instrument,
            InstrumentQuoteState quoteState,
            SpreadMetrics spreadMetrics,
            DepthMetrics depthMetrics,
            LiquidityQuality quality,
            Instant calculatedAt
    ) {
        Instant marketAsOf = quoteState != null ? quoteState.effectiveMarketTimestamp() : calculatedAt;
        Instant sourceEventTime = (quoteState != null && quoteState.exchangeTimestamp() != null)
                ? quoteState.exchangeTimestamp()
                : marketAsOf;
        Instant sourceReceivedTime = quoteState != null ? quoteState.ingressTimestamp() : calculatedAt;
        List<UUID> sourceEventIds = (quoteState != null && quoteState.lastProcessedEventId() != null)
                ? List.of(quoteState.lastProcessedEventId())
                : List.of();

        return new LiquiditySnapshot(
                UUID.randomUUID(),
                instrument.instrumentToken(),
                instrument.identity(),
                instrument.tradingSymbol(),
                instrument.underlyingSymbol(),
                instrument.category(),
                spreadMetrics,
                depthMetrics,
                quality,
                sourceEventIds,
                marketAsOf,
                sourceEventTime,
                sourceReceivedTime,
                calculatedAt,
                null
        );
    }

    private RollingSpreadStats recordAndComputeSpreadStability(long token, BigDecimal currentSpread) {
        if (currentSpread == null || currentSpread.compareTo(BigDecimal.ZERO) < 0) {
            return new RollingSpreadStats(null, null, null);
        }

        Deque<BigDecimal> deque = spreadHistoryByToken.computeIfAbsent(
                token, k -> new ArrayDeque<>(rollingStabilityWindowSize)
        );

        BigDecimal priorSpread = null;
        List<BigDecimal> windowCopy;

        synchronized (deque) {
            if (!deque.isEmpty()) {
                priorSpread = deque.peekLast();
            }
            deque.addLast(currentSpread);
            while (deque.size() > rollingStabilityWindowSize) {
                deque.removeFirst();
            }
            windowCopy = new ArrayList<>(deque);
        }

        BigDecimal spreadChange = priorSpread != null ? currentSpread.subtract(priorSpread) : null;
        int n = windowCopy.size();
        if (n < 2) {
            return new RollingSpreadStats(spreadChange, currentSpread.doubleValue(), null);
        }

        double sum = 0.0;
        for (BigDecimal s : windowCopy) {
            sum += s.doubleValue();
        }
        double mean = sum / (double) n;

        double sqDiffSum = 0.0;
        for (BigDecimal s : windowCopy) {
            double d = s.doubleValue() - mean;
            sqDiffSum += (d * d);
        }
        double stdDev = Math.sqrt(sqDiffSum / (double) (n - 1));

        return new RollingSpreadStats(spreadChange, mean, stdDev);
    }
}