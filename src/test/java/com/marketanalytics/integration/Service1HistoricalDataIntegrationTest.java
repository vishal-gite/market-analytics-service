package com.marketanalytics.integration;

import com.marketanalytics.instrument.client.MarketDataHistoricalCandleClient;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.realized.GarmanKlassVolatilityCalculator;
import com.marketanalytics.volatility.realized.LogReturnCalculator;
import com.marketanalytics.volatility.realized.ParkinsonVolatilityCalculator;
import com.marketanalytics.volatility.realized.RealizedVolatilityService;
import com.marketanalytics.volatility.realized.RogersSatchellVolatilityCalculator;
import com.marketanalytics.volatility.realized.RollingVolatilityCalculator;
import com.marketanalytics.volatility.realized.YangZhangVolatilityCalculator;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class Service1HistoricalDataIntegrationTest {

    @Test
    void loadsActualService1CandlesAndComputesRealizedVolatility() {
        String baseUrl = System.getenv("SERVICE1_LIVE_BASE_URL");
        String apiToken = System.getenv("SERVICE1_LIVE_API_TOKEN");
        Assumptions.assumeTrue(baseUrl != null && !baseUrl.isBlank()
                        && apiToken != null && !apiToken.isBlank(),
                "Set live Service 1 integration environment variables to run this test");

        MarketDataHistoricalCandleClient candleClient =
                new MarketDataHistoricalCandleClient(baseUrl, apiToken, 3_000, 15_000);
        RogersSatchellVolatilityCalculator rogersSatchell = new RogersSatchellVolatilityCalculator();
        RealizedVolatilityService volatilityService = new RealizedVolatilityService(
                new LogReturnCalculator(),
                candleClient,
                new RollingVolatilityCalculator(),
                new ParkinsonVolatilityCalculator(),
                new GarmanKlassVolatilityCalculator(),
                rogersSatchell,
                new YangZhangVolatilityCalculator(rogersSatchell),
                List.of(5, 15, 30, 60),
                252,
                375,
                1_500
        );
        Instant from = Instant.parse("2026-11-03T03:45:00Z");
        Instant to = Instant.parse("2026-11-10T10:00:00Z");

        List<IndexInstrument> instruments = List.of(
                new IndexInstrument("NIFTY", 256265L, true),
                new IndexInstrument("BANKNIFTY", 260105L, true),
                new IndexInstrument("NIFTY26N1725050CE", 11619330L, false),
                new IndexInstrument("NIFTY26N1725050PE", 11619586L, false),
                new IndexInstrument("BANKNIFTY26NOV59700CE", 15947522L, false),
                new IndexInstrument("BANKNIFTY26NOV59700PE", 15947778L, false),
                new IndexInstrument("NIFTY26NOVFUT", 15736578L, false),
                new IndexInstrument("BANKNIFTY26NOVFUT", 15735298L, false)
        );

        for (IndexInstrument instrument : instruments) {
            if (!instrument.isUnderlying()) {
                var candles = candleClient.fetchCandles(
                        instrument.token(), from, to, "1m");
                assertTrue(candles.size() >= 5,
                        instrument.symbol() + " did not return sufficient real candles");
                assertTrue(candles.stream().allMatch(candle -> candle.isClosed() && !candle.isSynthetic()),
                        instrument.symbol() + " returned an unclosed or synthetic candle");
                continue;
            }

            int loaded = volatilityService.loadHistoricalCandles(
                    instrument.symbol(), instrument.token(), from, to, "1m");
            RealizedVolatilityResult result =
                    volatilityService.computeForWindow(instrument.symbol(), "1m", 5);

            assertTrue(loaded >= 5, instrument.symbol() + " did not load sufficient real candles");
            assertTrue(result.sufficientObservations(),
                    instrument.symbol() + " did not produce sufficient realized-volatility observations");
            assertTrue(result.primaryRealizedVolatility() != null
                            && Double.isFinite(result.primaryRealizedVolatility()),
                    instrument.symbol() + " produced no finite close-to-close estimate");
            assertTrue(result.marketAsOfTimestamp().isBefore(to)
                            && !result.marketAsOfTimestamp().isBefore(from),
                    instrument.symbol() + " returned a market-as-of timestamp outside the requested range");
        }
    }

    private record IndexInstrument(String symbol, long token, boolean isUnderlying) {}
}
