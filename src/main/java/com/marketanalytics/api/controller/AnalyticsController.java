package com.marketanalytics.api.controller;

import com.marketanalytics.api.model.OptionAnalyticsProcessingResult;
import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.liquidity.service.LiquidityAnalyticsService;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.optionchain.service.OptionChainAnalyticsService;
import com.marketanalytics.publishing.service.AnalyticsPublicationFacade;
import com.marketanalytics.publishing.service.OptionAnalyticsProcessingService;
import com.marketanalytics.volatility.service.VolatilityAnalyticsService;
import com.marketanalytics.volatility.service.VolatilityAnalyticsService.UnderlyingVolatilityAnalyticsSnapshot;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.util.List;

@RestController
public class AnalyticsController {

    private final VolatilityAnalyticsService volatilityService;
    private final OptionChainAnalyticsService optionChainService;
    private final LiquidityAnalyticsService liquidityService;
    private final AnalyticsPublicationFacade publicationFacade;
    private final OptionAnalyticsProcessingService optionAnalyticsProcessingService;

    public AnalyticsController(
            VolatilityAnalyticsService volatilityService,
            OptionChainAnalyticsService optionChainService,
            LiquidityAnalyticsService liquidityService,
            AnalyticsPublicationFacade publicationFacade,
            OptionAnalyticsProcessingService optionAnalyticsProcessingService
    ) {
        this.volatilityService = volatilityService;
        this.optionChainService = optionChainService;
        this.liquidityService = liquidityService;
        this.publicationFacade = publicationFacade;
        this.optionAnalyticsProcessingService = optionAnalyticsProcessingService;
    }

    @PostMapping("/api/v1/analytics/options/{token}/process")
    public ResponseEntity<OptionAnalyticsProcessingResult> processOptionAnalytics(
            @PathVariable long token
    ) {
        OptionAnalyticsProcessingResult result =
                optionAnalyticsProcessingService.processOption(token, null);
        return result.available() && result.pricingPublished()
                ? ResponseEntity.ok(result)
                : ResponseEntity.unprocessableEntity().body(result);
    }

    @GetMapping("/api/v1/analytics/underlyings/{symbol}")
    public ResponseEntity<UnderlyingVolatilityAnalyticsSnapshot> getUnderlyingAnalytics(@PathVariable String symbol) {
        return volatilityService.computeUnderlyingVolatilitySnapshot(symbol, null)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/api/v1/analytics/options/chain")
    public ResponseEntity<OptionChainSnapshot> getOptionChain(
            @RequestParam String underlying,
            @RequestParam LocalDate expiry
    ) {
        return optionChainService.computeOptionChainSnapshot(underlying, expiry, null)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/api/v1/analytics/options/chain/publish")
    public ResponseEntity<OptionChainSnapshot> publishOptionChain(
            @RequestParam String underlying,
            @RequestParam LocalDate expiry
    ) {
        return optionChainService.computeOptionChainSnapshot(underlying, expiry, null)
                .map(publicationFacade::publishOptionChain)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/api/v1/analytics/instruments/{token}/liquidity")
    public ResponseEntity<LiquiditySnapshot> getInstrumentLiquidity(@PathVariable long token) {
        return liquidityService.computeLiquidityForToken(token, null)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/api/v1/analytics/instruments/{token}/liquidity/publish")
    public ResponseEntity<LiquiditySnapshot> publishInstrumentLiquidity(@PathVariable long token) {
        return liquidityService.computeLiquidityForToken(token, null)
                .map(publicationFacade::publishLiquidity)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/api/v1/analytics/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("MARKET-ANALYTICS-SERVICE-V1-HEALTHY");
    }
}