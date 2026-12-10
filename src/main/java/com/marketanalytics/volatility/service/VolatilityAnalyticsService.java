package com.marketanalytics.volatility.service;

import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.greeks.model.GreeksInput;
import com.marketanalytics.greeks.service.GreeksCalculationService;
import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.blackscholes.BlackScholesMertonModel;
import com.marketanalytics.pricing.carry.DividendYieldProvider;
import com.marketanalytics.pricing.carry.RiskFreeRateProvider;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import com.marketanalytics.pricing.iv.ImpliedVolatilityResult;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.synchronization.model.SynchronizationResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot.AlignedStrikePair;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import com.marketanalytics.volatility.implied.ImpliedVolatilitySurfaceBuilder;
import com.marketanalytics.volatility.model.ImpliedVolatilityObservation;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.model.VolatilityRegime;
import com.marketanalytics.volatility.model.VolatilitySkewResult;
import com.marketanalytics.volatility.model.VolatilitySurface;
import com.marketanalytics.volatility.model.VolatilityTermStructure;
import com.marketanalytics.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.marketanalytics.volatility.realized.RealizedVolatilityService;
import com.marketanalytics.volatility.regime.VolatilityRegimeDetector;
import com.marketanalytics.volatility.skew.VolatilitySkewCalculator;
import com.marketanalytics.volatility.termstructure.VolatilityTermStructureBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Primary application service facade for Module 7 (Volatility Analytics Engine).
 * Coordinates Realized Volatility (5 estimators), Implied Volatility Surface, Skew (Put/Call + 25-Delta RR/BF),
 * Term Structure, and Volatility Regime Detection.
 */
@Service
public class VolatilityAnalyticsService {

    private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");

    private record SurfaceCacheKey(String underlying, LocalDate expiry) {}

    public record ExpiryVolatilityBundle(
            VolatilitySurface surface,
            VolatilitySkewResult skew
    ) {}

    public record UnderlyingVolatilityAnalyticsSnapshot(
            String underlyingSymbol,
            BigDecimal spotPrice,
            Double return1m,
            Double return5m,
            Double return15m,
            Double return30m,
            Map<Integer, RealizedVolatilityResult> realizedVolatilityByWindow,
            VolatilitySurface frontExpirySurface,
            VolatilitySkewResult frontExpirySkew,
            VolatilityTermStructure termStructure,
            VolatilityRegime volatilityRegime,
            Instant marketAsOfTimestamp,
            Instant calculatedAt
    ) {}

    private final RealizedVolatilityService realizedVolatilityService;
    private final ImpliedVolatilitySurfaceBuilder surfaceBuilder;
    private final VolatilitySkewCalculator skewCalculator;
    private final VolatilityTermStructureBuilder termStructureBuilder;
    private final VolatilityRegimeDetector regimeDetector;

    private final InstrumentRegistryService instrumentRegistryService;
    private final MarketStateService marketStateService;
    private final MarketSnapshotBuilder snapshotBuilder;
    private final BrentImpliedVolatilitySolver ivSolver;
    private final BlackScholesMertonModel bsmModel;
    private final RiskFreeRateProvider riskFreeRateProvider;
    private final DividendYieldProvider dividendYieldProvider;
    private final GreeksCalculationService greeksCalculationService;
    private final PricingModelType pricingModelType;

    private final ConcurrentHashMap<SurfaceCacheKey, ExpiryVolatilityBundle> latestSurfaceCache = new ConcurrentHashMap<>();

    public VolatilityAnalyticsService(
            RealizedVolatilityService realizedVolatilityService,
            ImpliedVolatilitySurfaceBuilder surfaceBuilder,
            VolatilitySkewCalculator skewCalculator,
            VolatilityTermStructureBuilder termStructureBuilder,
            VolatilityRegimeDetector regimeDetector,
            InstrumentRegistryService instrumentRegistryService,
            MarketStateService marketStateService,
            MarketSnapshotBuilder snapshotBuilder,
            BrentImpliedVolatilitySolver ivSolver,
            BlackScholesMertonModel bsmModel,
            RiskFreeRateProvider riskFreeRateProvider,
            DividendYieldProvider dividendYieldProvider,
            GreeksCalculationService greeksCalculationService,
            @Value("${analytics.pricing.model:BLACK_SCHOLES_MERTON}") String modelName
    ) {
        this.realizedVolatilityService = realizedVolatilityService;
        this.surfaceBuilder = surfaceBuilder;
        this.skewCalculator = skewCalculator;
        this.termStructureBuilder = termStructureBuilder;
        this.regimeDetector = regimeDetector;
        this.instrumentRegistryService = instrumentRegistryService;
        this.marketStateService = marketStateService;
        this.snapshotBuilder = snapshotBuilder;
        this.ivSolver = ivSolver;
        this.bsmModel = bsmModel;
        this.riskFreeRateProvider = riskFreeRateProvider;
        this.dividendYieldProvider = dividendYieldProvider;
        this.greeksCalculationService = greeksCalculationService;
        try {
            this.pricingModelType = PricingModelType.valueOf(modelName.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Unsupported analytics.pricing.model: " + modelName, e);
        }
    }

    /**
     * Ingests a finalized candle bar into the Realized Volatility engine.
     * Excludes synthetic or unclosed candles automatically.
     */
    public boolean recordClosedCandleForRealizedVol(String underlyingSymbol, OhlcBarObservation bar) {
        return realizedVolatilityService.recordCandleBar(underlyingSymbol, bar);
    }

    /**
     * Computes ImpliedVolatilitySurface and VolatilitySkewResult for a specific underlying and expiry.
     */
    public Optional<ExpiryVolatilityBundle> computeExpirySurfaceAndSkew(
            String underlyingSymbol,
            LocalDate expiryDate,
            Instant valuationTimestamp
    ) {
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Instant effectiveNow = valuationTimestamp != null ? valuationTimestamp : Instant.now();

        SynchronizationResult syncResult = snapshotBuilder.buildVolatilitySurfaceSnapshot(
                normSymbol, expiryDate, effectiveNow
        );
        if (!syncResult.isUsableForCalculation()) {
            return Optional.empty();
        }

        SynchronizedMarketSnapshot snapshot = syncResult.snapshot();
        BigDecimal spotPrice = snapshot.underlyingSpotPrice().orElse(null);
        if (spotPrice == null || spotPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return Optional.empty();
        }

        BigDecimal forwardPrice = snapshot.primaryFuturesState() != null
                && expiryDate.equals(snapshot.primaryFuturesState().expiryDate())
                ? snapshot.primaryFuturesState().lastPrice()
                : null;
        if (pricingModelType == PricingModelType.BLACK_76
                && (forwardPrice == null || forwardPrice.signum() <= 0)) {
            return Optional.empty();
        }

        LocalDate valDate = snapshot.marketAsOfTimestamp().atZone(IST_ZONE).toLocalDate();
        double riskFreeRate = riskFreeRateProvider.getRiskFreeRate(valDate, normSymbol);
        double dividendYield = dividendYieldProvider.getDividendYield(valDate, normSymbol);
        double timeToExpiryYears = instrumentRegistryService.computeTimeToExpiryInYears(
                expiryDate,
                snapshot.marketAsOfTimestamp(),
                greeksCalculationService.getConfiguredConvention().thetaDayCountBasis()
        );

        List<ImpliedVolatilityObservation> ivObservations = new ArrayList<>(snapshot.alignedOptionChain().size() * 2);
        for (AlignedStrikePair pair : snapshot.alignedOptionChain()) {
            if (pair.callContract() != null && pair.callState() != null && pair.callQuoteFresh()) {
                ImpliedVolatilityObservation callObs = evaluateSingleContractIvAndGreeks(
                        pair.callContract(),
                        pair.callState(),
                        spotPrice,
                        forwardPrice,
                        timeToExpiryYears,
                        riskFreeRate,
                        dividendYield,
                        snapshot
                );
                if (callObs != null) {
                    ivObservations.add(callObs);
                }
            }
            if (pair.putContract() != null && pair.putState() != null && pair.putQuoteFresh()) {
                ImpliedVolatilityObservation putObs = evaluateSingleContractIvAndGreeks(
                        pair.putContract(),
                        pair.putState(),
                        spotPrice,
                        forwardPrice,
                        timeToExpiryYears,
                        riskFreeRate,
                        dividendYield,
                        snapshot
                );
                if (putObs != null) {
                    ivObservations.add(putObs);
                }
            }
        }

        NavigableSet<BigDecimal> listedStrikes = instrumentRegistryService.getAvailableStrikes(normSymbol, expiryDate);
        VolatilitySurface surface = surfaceBuilder.buildSurface(
                normSymbol,
                expiryDate,
                spotPrice,
                forwardPrice,
                timeToExpiryYears,
                listedStrikes,
                ivObservations,
                snapshot.marketAsOfTimestamp()
        );

        VolatilitySkewResult skew = skewCalculator.calculateSkew(surface);
        ExpiryVolatilityBundle bundle = new ExpiryVolatilityBundle(surface, skew);
        latestSurfaceCache.put(new SurfaceCacheKey(normSymbol, expiryDate), bundle);

        return Optional.of(bundle);
    }

    /**
     * Computes the complete UnderlyingVolatilityAnalyticsSnapshot (1m/5m/15m/30m returns,
     * rolling RV windows, IV surface, Skew, Term Structure, and Volatility Regime).
     */
    public Optional<UnderlyingVolatilityAnalyticsSnapshot> computeUnderlyingVolatilitySnapshot(
            String underlyingSymbol,
            Instant valuationTimestamp
    ) {
        String normSymbol = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Optional<UnderlyingMarketState> spotStateOpt = marketStateService.getUnderlyingState(normSymbol);
        if (spotStateOpt.isEmpty()) {
            return Optional.empty();
        }

        UnderlyingMarketState spotState = spotStateOpt.get();
        BigDecimal spotPrice = spotState.spotPrice();
        Instant effectiveNow = valuationTimestamp != null ? valuationTimestamp : Instant.now();

        // 1. Multi-horizon log returns (1m, 5m, 15m, 30m)
        Double return1m = realizedVolatilityService.computeHorizonLogReturn(normSymbol, 1).orElse(null);
        Double return5m = realizedVolatilityService.computeHorizonLogReturn(normSymbol, 5).orElse(null);
        Double return15m = realizedVolatilityService.computeHorizonLogReturn(normSymbol, 15).orElse(null);
        Double return30m = realizedVolatilityService.computeHorizonLogReturn(normSymbol, 30).orElse(null);

        // 2. Realized Volatility across all configured windows (5, 15, 30, 60)
        Map<Integer, RealizedVolatilityResult> rvByWindow = realizedVolatilityService.computeAllConfiguredWindows(normSymbol, "1m");

        // 3. Build surfaces across active expiries for Term Structure
        List<LocalDate> listedExpiries = instrumentRegistryService.getAvailableOptionExpiries(normSymbol);
        LocalDate currentDate = spotState.exchangeTimestamp().atZone(IST_ZONE).toLocalDate();
        List<LocalDate> activeExpiries = listedExpiries.stream()
                .filter(exp -> !exp.isBefore(currentDate))
                .limit(4) // Evaluate up to 4 active expiries for term structure
                .toList();

        List<VolatilitySurface> surfaces = new ArrayList<>();
        VolatilitySurface frontSurface = null;
        VolatilitySkewResult frontSkew = null;

        for (LocalDate expiry : activeExpiries) {
            Optional<ExpiryVolatilityBundle> bundleOpt = computeExpirySurfaceAndSkew(normSymbol, expiry, effectiveNow);
            if (bundleOpt.isPresent()) {
                ExpiryVolatilityBundle bundle = bundleOpt.get();
                surfaces.add(bundle.surface());
                if (frontSurface == null) {
                    frontSurface = bundle.surface();
                    frontSkew = bundle.skew();
                }
            }
        }

        // 4. Build Volatility Term Structure
        VolatilityTermStructure termStructure = termStructureBuilder.buildTermStructure(
                normSymbol,
                spotPrice,
                activeExpiries,
                surfaces,
                spotState.exchangeTimestamp()
        );

        // 5. Detect Volatility Regime
        Double indiaVixDecimal = marketStateService.getIndiaVixState()
                .map(v -> v.spotPrice().doubleValue() / 100.0)
                .orElse(null);

        RealizedVolatilityResult shortRvRes = rvByWindow.getOrDefault(5, rvByWindow.values().stream().findFirst().orElse(null));
        RealizedVolatilityResult longRvRes = rvByWindow.getOrDefault(60, rvByWindow.getOrDefault(30, shortRvRes));

        Double shortRv = shortRvRes != null ? shortRvRes.primaryRealizedVolatility() : null;
        Double longRv = longRvRes != null ? longRvRes.primaryRealizedVolatility() : null;
        Double frontAtmIv = frontSurface != null
                ? (frontSurface.forwardInterpolatedAtmIv() != null ? frontSurface.forwardInterpolatedAtmIv() : frontSurface.atmCompositeIv())
                : null;

        VolatilityRegime regime = regimeDetector.detectRegime(
                normSymbol,
                indiaVixDecimal,
                shortRv,
                longRv,
                frontAtmIv,
                spotState.exchangeTimestamp()
        );

        return Optional.of(new UnderlyingVolatilityAnalyticsSnapshot(
                normSymbol,
                spotPrice,
                return1m,
                return5m,
                return15m,
                return30m,
                Map.copyOf(rvByWindow),
                frontSurface,
                frontSkew,
                termStructure,
                regime,
                spotState.exchangeTimestamp(),
                Instant.now()
        ));
    }

    public Optional<ExpiryVolatilityBundle> getLatestCachedSurfaceAndSkew(String underlyingSymbol, LocalDate expiryDate) {
        if (underlyingSymbol == null || expiryDate == null) {
            return Optional.empty();
        }
        String norm = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        return Optional.ofNullable(latestSurfaceCache.get(new SurfaceCacheKey(norm, expiryDate)));
    }

    public Collection<ExpiryVolatilityBundle> getAllCachedSurfaces() {
        return latestSurfaceCache.values();
    }

    private ImpliedVolatilityObservation evaluateSingleContractIvAndGreeks(
            OptionContractMetadata contract,
            OptionMarketState state,
            BigDecimal spotPrice,
            BigDecimal forwardPrice,
            double timeToExpiryYears,
            double riskFreeRate,
            double dividendYield,
            SynchronizedMarketSnapshot snapshot
    ) {
        if (timeToExpiryYears <= 0.0) {
            return null;
        }

        BigDecimal bid = state.bestBidPrice(), ask = state.bestAskPrice();
        if (bid == null || ask == null || bid.signum() <= 0 || ask.compareTo(bid) < 0) return null;
        BigDecimal primaryPrice = bid.add(ask).divide(BigDecimal.valueOf(2));
        String priceSource = "MID_PRICE";

        if (primaryPrice == null || primaryPrice.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }

        PricingInput primaryInput = new PricingInput(
                contract.instrumentToken(),
                contract.underlyingSymbol(),
                contract.expiryDate(),
                spotPrice,
                forwardPrice,
                contract.strikePrice(),
                primaryPrice,
                state.bestBidPrice(),
                state.bestAskPrice(),
                contract.optionType(),
                timeToExpiryYears,
                riskFreeRate,
                dividendYield,
                contract.tickSize(),
                priceSource
        );

        ImpliedVolatilityResult ivResult = ivSolver.solve(primaryInput, pricingModelType);
        Double primaryIv = ivResult.isSuccess() ? ivResult.impliedVolatility() : null;

        // Also compute Bid IV and Ask IV where two-sided quotes are available (Section 9.2 requirement)
        Double bidIv = solveSideIv(contract, spotPrice, forwardPrice, state.bestBidPrice(), timeToExpiryYears, riskFreeRate, dividendYield, "BID");
        Double askIv = solveSideIv(contract, spotPrice, forwardPrice, state.bestAskPrice(), timeToExpiryYears, riskFreeRate, dividendYield, "ASK");

        Double delta = null;
        Double gamma = null;
        Double vega = null;
        Double theta = null;

        if (primaryIv != null) {
            GreeksInput greeksInput = GreeksInput.fromPricing(
                    primaryInput,
                    contract.identity(),
                    primaryIv,
                    pricingModelType,
                    greeksCalculationService.getConfiguredConvention(),
                    snapshot.marketAsOfTimestamp(),
                    state.exchangeTimestamp(),
                    state.quoteState().ingressTimestamp()
            );
            GreeksCalculationResult greeksRes = greeksCalculationService.calculateGreeks(greeksInput);
            if (greeksRes.isValid() && greeksRes.greeks() != null) {
                delta = greeksRes.greeks().delta();
                gamma = greeksRes.greeks().gamma();
                vega = greeksRes.greeks().vegaPerIvPoint();
                theta = greeksRes.greeks().thetaPerDay();
            }
        }

        return new ImpliedVolatilityObservation(
                contract.instrumentToken(),
                contract.identity(),
                contract.underlyingSymbol(),
                contract.expiryDate(),
                contract.strikePrice(),
                contract.optionType(),
                spotPrice,
                forwardPrice,
                primaryPrice,
                state.bestBidPrice(),
                state.bestAskPrice(),
                priceSource,
                primaryIv,
                bidIv,
                askIv,
                delta,
                gamma,
                vega,
                theta,
                timeToExpiryYears,
                ivResult.isSuccess(),
                state.quoteState().quoteQualityStatus(),
                state.exchangeTimestamp(),
                Instant.now()
        );
    }

    private Double solveSideIv(
            OptionContractMetadata contract,
            BigDecimal spotPrice,
            BigDecimal forwardPrice,
            BigDecimal sidePrice,
            double timeToExpiryYears,
            double riskFreeRate,
            double dividendYield,
            String sideLabel
    ) {
        if (sidePrice == null || sidePrice.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }
        PricingInput sideInput = new PricingInput(
                contract.instrumentToken(),
                contract.underlyingSymbol(),
                contract.expiryDate(),
                spotPrice,
                forwardPrice,
                contract.strikePrice(),
                sidePrice,
                sidePrice,
                sidePrice,
                contract.optionType(),
                timeToExpiryYears,
                riskFreeRate,
                dividendYield,
                contract.tickSize(),
                sideLabel
        );
        ImpliedVolatilityResult result = ivSolver.solve(sideInput, pricingModelType);
        return result.isSuccess() ? result.impliedVolatility() : null;
    }
}