package com.marketanalytics.publishing.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.instrument.model.InstrumentIdentity;
import com.marketanalytics.greeks.model.GreeksCalculationResult;
import com.marketanalytics.liquidity.model.LiquiditySnapshot;
import com.marketanalytics.optionchain.model.OptionChainSnapshot;
import com.marketanalytics.pricing.model.PricingResult;
import com.marketanalytics.pricing.model.PricingInput;
import com.marketanalytics.quality.model.MetricQualityResult;
import com.marketanalytics.synchronization.model.SynchronizedMarketSnapshot;
import com.marketanalytics.volatility.model.RealizedVolatilityResult;
import com.marketanalytics.volatility.model.VolatilitySurface;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.Timestamp;
import java.sql.Types;

@Repository
public class JdbcAnalyticsSnapshotRepository implements AnalyticsSnapshotRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public JdbcAnalyticsSnapshotRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    @Transactional
    public void savePricing(PricingResult result) {
        String sql = """
            INSERT INTO analytics_pricing_snapshot (
                time, instrument_token, model_type, theoretical_price, market_price,
                price_source, implied_volatility, iv_convergence_status, iv_iterations, calculated_at
            ) VALUES (:time, :token, :model, :theo, :mkt, :src, :iv, :status, :iters, :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(result.marketAsOfTimestamp()))
                .addValue("token", result.instrumentToken())
                .addValue("model", result.modelType().name())
                .addValue("theo", result.theoreticalPrice())
                .addValue("mkt", result.marketPrice())
                .addValue("src", result.priceSource())
                .addValue("iv", result.impliedVolatility(), Types.DOUBLE)
                .addValue("status", result.ivConvergenceStatus().name())
                .addValue("iters", result.ivIterations())
                .addValue("calcAt", Timestamp.from(result.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void savePricing(
            PricingResult result,
            PricingInput input,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    ) {
        String sql = """
            INSERT INTO analytics_pricing_snapshot (
                time, instrument_token, model_type, theoretical_price, market_price,
                price_source, implied_volatility, iv_convergence_status, iv_iterations, calculated_at,
                underlying_symbol, trading_symbol, exchange, strike, option_type, expiry_date,
                source_event_timestamp, source_received_timestamp, source_event_ids,
                instrument_identity_json, quality_status, quality_json, model_version
            ) VALUES (
                :time, :token, :model, :theo, :mkt, :src, :iv, :status, :iters, :calcAt,
                :underlying, :symbol, :exchange, :strike, :optionType, :expiry,
                :sourceEventAt, :sourceReceivedAt, CAST(:sourceIds AS jsonb),
                CAST(:identity AS jsonb), :qualityStatus, CAST(:quality AS jsonb), :modelVersion
            )
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(result.marketAsOfTimestamp()))
                .addValue("token", result.instrumentToken())
                .addValue("model", result.modelType().name())
                .addValue("theo", result.theoreticalPrice())
                .addValue("mkt", result.marketPrice())
                .addValue("src", result.priceSource())
                .addValue("iv", result.impliedVolatility(), Types.DOUBLE)
                .addValue("status", result.ivConvergenceStatus().name())
                .addValue("iters", result.ivIterations())
                .addValue("calcAt", Timestamp.from(result.calculatedAt()))
                .addValue("underlying", input.underlyingSymbol())
                .addValue("symbol", identity.tradingSymbol())
                .addValue("exchange", identity.exchange())
                .addValue("strike", input.strikePrice())
                .addValue("optionType", input.optionType().name())
                .addValue("expiry", Date.valueOf(input.expiryDate()))
                .addValue("sourceEventAt", Timestamp.from(source.sourceEventTimestamp()))
                .addValue("sourceReceivedAt", Timestamp.from(source.sourceReceivedTimestamp()))
                .addValue("sourceIds", serialize(source.extractSourceEventIds()))
                .addValue("identity", serialize(identity))
                .addValue("qualityStatus", quality.status().name())
                .addValue("quality", serialize(quality))
                .addValue("modelVersion", "market-analytics-service");
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveGreeks(GreeksCalculationResult result) {
        if (!result.isValid() || result.greeks() == null) return;
        String sql = """
            INSERT INTO analytics_greeks_snapshot (
                time, instrument_token, delta, gamma, theta_per_day, vega_per_iv_point, rho, calculated_at
            ) VALUES (:time, :token, :delta, :gamma, :theta, :vega, :rho, :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(result.marketAsOfTimestamp() != null
                        ? result.marketAsOfTimestamp() : result.calculatedAt()))
                .addValue("token", result.instrumentToken())
                .addValue("delta", result.greeks().delta())
                .addValue("gamma", result.greeks().gamma())
                .addValue("theta", result.greeks().thetaPerDay())
                .addValue("vega", result.greeks().vegaPerIvPoint())
                .addValue("rho", result.greeks().rhoPerRatePoint())
                .addValue("calcAt", Timestamp.from(result.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveGreeks(
            GreeksCalculationResult result,
            InstrumentIdentity identity,
            MetricQualityResult quality,
            SynchronizedMarketSnapshot source
    ) {
        if (!result.isValid() || result.greeks() == null) return;
        var input = result.input();
        String sql = """
            INSERT INTO analytics_greeks_snapshot (
                time, instrument_token, delta, gamma, theta_per_day, vega_per_iv_point, rho, calculated_at,
                underlying_symbol, trading_symbol, exchange, strike, option_type, expiry_date,
                source_event_timestamp, source_received_timestamp, source_event_ids, instrument_identity_json,
                quality_status, quality_json, model_type, model_version
            ) VALUES (
                :time, :token, :delta, :gamma, :theta, :vega, :rho, :calcAt,
                :underlying, :symbol, :exchange, :strike, :optionType, :expiry,
                :sourceEventAt, :sourceReceivedAt, CAST(:sourceIds AS jsonb), CAST(:identity AS jsonb),
                :qualityStatus, CAST(:quality AS jsonb), :model, :modelVersion
            )
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(result.marketAsOfTimestamp()))
                .addValue("token", result.instrumentToken())
                .addValue("delta", result.greeks().delta())
                .addValue("gamma", result.greeks().gamma())
                .addValue("theta", result.greeks().thetaPerDay())
                .addValue("vega", result.greeks().vegaPerIvPoint())
                .addValue("rho", result.greeks().rhoPerRatePoint())
                .addValue("calcAt", Timestamp.from(result.calculatedAt()))
                .addValue("underlying", input.underlyingSymbol())
                .addValue("symbol", identity.tradingSymbol())
                .addValue("exchange", identity.exchange())
                .addValue("strike", input.strikePrice())
                .addValue("optionType", input.optionType().name())
                .addValue("expiry", Date.valueOf(input.expiryDate()))
                .addValue("sourceEventAt", Timestamp.from(result.sourceEventTimestamp()))
                .addValue("sourceReceivedAt", Timestamp.from(result.sourceReceivedTimestamp()))
                .addValue("sourceIds", serialize(source.extractSourceEventIds()))
                .addValue("identity", serialize(identity))
                .addValue("qualityStatus", quality.status().name())
                .addValue("quality", serialize(quality))
                .addValue("model", input.pricingModelType().name())
                .addValue("modelVersion", "market-analytics-service");
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveLiquidity(LiquiditySnapshot snapshot) {
        String sql = """
            INSERT INTO analytics_liquidity_snapshot (
                time, instrument_token, absolute_spread, relative_spread_pct, quality_status, calculated_at
            ) VALUES (:time, :token, :spread, :relPct, :status, :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(snapshot.marketAsOfTimestamp()))
                .addValue("token", snapshot.instrumentToken())
                .addValue("spread", snapshot.spreadMetrics().absoluteSpread())
                .addValue("relPct", snapshot.spreadMetrics().relativeSpreadPercent(), Types.DOUBLE)
                .addValue("status", snapshot.quality().status().name())
                .addValue("calcAt", Timestamp.from(snapshot.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveRealizedVolatility(RealizedVolatilityResult result) {
        String sql = """
            INSERT INTO analytics_underlying_snapshot (
                time, underlying_symbol, timeframe_code, window_periods, realized_volatility, calculated_at
            ) VALUES (:time, :sym, :tf, :win, :rv, :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(result.marketAsOfTimestamp()))
                .addValue("sym", result.underlyingSymbol())
                .addValue("tf", result.barTimeframeCode())
                .addValue("win", result.windowPeriods())
                .addValue("rv", result.primaryRealizedVolatility(), Types.DOUBLE)
                .addValue("calcAt", Timestamp.from(result.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveVolatilitySurface(VolatilitySurface surface) {
        String sql = """
            INSERT INTO analytics_volatility_surface (
                time, underlying_symbol, expiry_date, atm_iv, surface_json, calculated_at
            ) VALUES (:time, :sym, :expiry, :atmIv, CAST(:json AS jsonb), :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(surface.marketAsOfTimestamp()))
                .addValue("sym", surface.underlyingSymbol())
                .addValue("expiry", Date.valueOf(surface.expiryDate()))
                .addValue("atmIv", surface.atmCompositeIv(), Types.DOUBLE)
                .addValue("json", serialize(surface))
                .addValue("calcAt", Timestamp.from(surface.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    @Override
    @Transactional
    public void saveOptionChain(OptionChainSnapshot snapshot) {
        String sql = """
            INSERT INTO analytics_option_chain_snapshot (
                time, underlying_symbol, expiry_date, pcr_oi, max_pain, chain_json, calculated_at
            ) VALUES (:time, :sym, :expiry, :pcr, :maxPain, CAST(:json AS jsonb), :calcAt)
            ON CONFLICT DO NOTHING
        """;
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("time", Timestamp.from(snapshot.marketAsOfTimestamp()))
                .addValue("sym", snapshot.underlyingSymbol())
                .addValue("expiry", Date.valueOf(snapshot.expiryDate()))
                .addValue("pcr", snapshot.expiryAnalytics().pcrOiOverall(), Types.DOUBLE)
                .addValue("maxPain", snapshot.expiryAnalytics().maxPainStrike())
                .addValue("json", serialize(snapshot))
                .addValue("calcAt", Timestamp.from(snapshot.calculatedAt()));
        jdbcTemplate.update(sql, p);
    }

    private String serialize(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed serializing analytics snapshot " + value.getClass().getSimpleName(), e);
        }
    }
}