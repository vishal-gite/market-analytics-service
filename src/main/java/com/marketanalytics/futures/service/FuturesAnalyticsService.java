package com.marketanalytics.futures.service;

import com.marketanalytics.futures.basis.AnnualizedBasisCalculator;
import com.marketanalytics.futures.basis.FuturesBasisCalculator;
import com.marketanalytics.futures.basis.ImpliedCarryCalculator;
import com.marketanalytics.futures.model.FuturesAnalytics;
import com.marketanalytics.futures.model.FuturesBasis;
import com.marketanalytics.futures.model.FuturesExpirySnapshot;
import com.marketanalytics.futures.model.FuturesQuality;
import com.marketanalytics.futures.spread.InterExpirySpreadCalculator;
import com.marketanalytics.instrument.client.InstrumentMasterSnapshotClient;
import com.marketanalytics.instrument.client.MarketDataCalendarClient;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.model.FuturesMarketState;
import com.marketanalytics.marketstate.model.UnderlyingMarketState;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.pricing.carry.RiskFreeRateProvider;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Service
public class FuturesAnalyticsService {

    private final MarketStateService marketStateService;
    private final InstrumentRegistryService instrumentRegistryService;
    private final FuturesBasisCalculator basisCalculator;
    private final AnnualizedBasisCalculator annualizedBasisCalculator;
    private final ImpliedCarryCalculator impliedCarryCalculator;
    private final InterExpirySpreadCalculator spreadCalculator;
    private final RiskFreeRateProvider riskFreeRateProvider;

    public FuturesAnalyticsService(
            MarketStateService marketStateService,
            InstrumentRegistryService instrumentRegistryService,
            FuturesBasisCalculator basisCalculator,
            AnnualizedBasisCalculator annualizedBasisCalculator,
            ImpliedCarryCalculator impliedCarryCalculator,
            InterExpirySpreadCalculator spreadCalculator,
            RiskFreeRateProvider riskFreeRateProvider
    ) {
        this.marketStateService = marketStateService;
        this.instrumentRegistryService = instrumentRegistryService;
        this.basisCalculator = basisCalculator;
        this.annualizedBasisCalculator = annualizedBasisCalculator;
        this.impliedCarryCalculator = impliedCarryCalculator;
        this.spreadCalculator = spreadCalculator;
        this.riskFreeRateProvider = riskFreeRateProvider;
    }

    public Optional<FuturesExpirySnapshot> computeFuturesCurveSnapshot(String underlyingSymbol, Instant valuationTimestamp) {
        String normUnderlying = InstrumentMasterSnapshotClient.normalizeUnderlyingSymbol(underlyingSymbol);
        Optional<UnderlyingMarketState> spotOpt = marketStateService.getUnderlyingState(normUnderlying);
        if (spotOpt.isEmpty()) {
            return Optional.empty();
        }
        UnderlyingMarketState spotState = spotOpt.get();
        BigDecimal spotPrice = spotState.spotPrice();
        Instant effectiveNow = valuationTimestamp != null ? valuationTimestamp : Instant.now();
        LocalDate valDate = effectiveNow.atZone(MarketDataCalendarClient.IST_ZONE).toLocalDate();
        double r = riskFreeRateProvider.getRiskFreeRate(valDate, normUnderlying);

        List<FuturesMarketState> futStates = marketStateService.getFuturesStates(normUnderlying);
        if (futStates.isEmpty()) {
            return Optional.empty();
        }

        List<FuturesAnalytics> analyticsList = new ArrayList<>(futStates.size());
        LocalDate nearExpiry = null;
        LocalDate nextExpiry = null;
        BigDecimal nearPrice = null;
        BigDecimal nextPrice = null;

        for (int i = 0; i < futStates.size(); i++) {
            FuturesMarketState fState = futStates.get(i);
            LocalDate exp = fState.expiryDate();
            BigDecimal fPrice = fState.lastPrice();

            if (i == 0) { nearExpiry = exp; nearPrice = fPrice; }
            else if (i == 1) { nextExpiry = exp; nextPrice = fPrice; }

            double tYears = instrumentRegistryService.computeTimeToExpiryInYears(exp, effectiveNow, 365);
            BigDecimal absBasis = basisCalculator.calculateAbsoluteBasis(spotPrice, fPrice);
            Double annBasis = annualizedBasisCalculator.calculate(spotPrice, fPrice, tYears);
            Double carry = impliedCarryCalculator.calculate(spotPrice, fPrice, tYears);

            FuturesBasis basis = new FuturesBasis(
                    normUnderlying, exp, spotPrice, fPrice, absBasis, annBasis, carry,
                    fState.exchangeTimestamp(), Instant.now()
            );

            FuturesQuality quality = new FuturesQuality(
                    true, true, fState.openInterest() != null,
                    fState.exchangeTimestamp(), List.of()
            );

            analyticsList.add(new FuturesAnalytics(
                    fState.instrumentToken(),
                    fState.contractMetadata().tradingSymbol(),
                    normUnderlying,
                    exp,
                    fPrice,
                    fState.openInterest(),
                    fState.openInterestDelta(),
                    fState.cumulativeVolume(),
                    fState.intervalVolumeDelta(),
                    basis,
                    quality,
                    fState.exchangeTimestamp(),
                    Instant.now()
            ));
        }

        BigDecimal calendarSpread = spreadCalculator.calculateSpread(nextPrice, nearPrice);

        return Optional.of(new FuturesExpirySnapshot(
                normUnderlying,
                nearExpiry,
                nextExpiry,
                calendarSpread,
                analyticsList,
                spotState.exchangeTimestamp(),
                Instant.now()
        ));
    }
}