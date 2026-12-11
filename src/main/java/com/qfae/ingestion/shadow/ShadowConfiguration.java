package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.iv.BrentImpliedVolatilitySolver;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.Topology;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(ShadowConfiguration.Settings.class)
class ShadowConfiguration {
    @ConfigurationProperties("qfae.shadow")
    record Settings(String bootstrapServers,
                    @DefaultValue("qfae-shadow") String namespace,
                    Path manifest,
                    @DefaultValue("./.qfae-streams") Path stateDirectory,
                    @DefaultValue("false") boolean bootstrapFromEarliest,
                    @DefaultValue("1") int threads,
                    @DefaultValue("32") int quoteHistory,
                    @DefaultValue("1h") Duration dedupRetention,
                    @DefaultValue("4294967296") long topicBudgetBytes,
                    @DefaultValue({"marketdata.ticks.normalized", "marketdata.candles.1m",
                            "marketdata.candles.5m", "marketdata.candles.15m", "marketdata.candles.corrected"})
                    List<String> sourceTopics) {
        Settings {
            if (bootstrapServers == null || bootstrapServers.isBlank() || manifest == null
                    || !namespace.matches("qfae-shadow[a-z0-9-]{0,35}") || threads < 1 || threads > 8
                    || quoteHistory < 1 || quoteHistory > 64 || dedupRetention.compareTo(Duration.ofMinutes(1)) < 0
                    || dedupRetention.compareTo(Duration.ofDays(2)) > 0
                    || topicBudgetBytes < 1_048_576L
                    || sourceTopics.isEmpty() || sourceTopics.stream().anyMatch(t -> !MbdcObservationDecoder.isObservationTopic(t))
                    || sourceTopics.stream().distinct().count() != sourceTopics.size()) {
                throw new IllegalArgumentException("Invalid shadow runtime configuration");
            }
        }
    }

    record Deployment(String epoch, int partitions, BigDecimal strikeBucketWidth,
                      List<RoutingPlan.Placement> placements, ReferenceSnapshot.Manifest references,
                      Map<String, String> topicIds, List<ChainCut.Automatic> autoCuts,
                      List<VolatilityCutWork.Policy> volatilityWindows, LiveIvHistory.Policy ivHistory) {}

    static ObjectMapper codec(ObjectMapper base) {
        return base.copy()
                .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Bean
    @DependsOnDatabaseInitialization
    ShadowRuntime shadowMarketState(Settings settings, ObjectMapper mapper, MeterRegistry metrics,
                                   BrentImpliedVolatilitySolver solver, JdbcTemplate jdbc,
                                   @Value("${qfae.shadow.chain-cuts-enabled:false}") boolean cutsEnabled,
                                   @Value("${qfae.shadow.chain-causal-enabled:false}") boolean causalEnabled,
                                   @Value("${qfae.shadow.reference-refresh-enabled:false}") boolean refreshEnabled,
                                   @Value("${qfae.shadow.reference-rate-series:}") String rateSeries,
                                   @Value("${qfae.shadow.candle-evidence-enabled:false}") boolean candleEvidenceEnabled) throws java.io.IOException {
        ObjectMapper json = codec(mapper);
        if (Files.size(settings.manifest()) > 8 * 1024 * 1024) {
            throw new IllegalArgumentException("Shadow deployment manifest exceeds 8 MiB");
        }
        byte[] manifest = Files.readAllBytes(settings.manifest());
        if (manifest.length > 8 * 1024 * 1024) {
            throw new IllegalArgumentException("Shadow deployment manifest exceeds 8 MiB");
        }
        Deployment config = json.readValue(manifest, Deployment.class);
        var routing = RoutingPlan.from(config.epoch(), config.partitions(), config.strikeBucketWidth(), config.placements());
        var references = new ReferenceSnapshot(config.references());
        routing.validateReferences(config.references());
        var topics = ShadowTopology.Topics.from(settings.namespace(), config.epoch());
        // Include state-shaping policies so inconsistent workers cannot share an active epoch.
        String fingerprint = MbdcObservationDecoder.digest(json.writeValueAsBytes(List.of(
                "source-event-dedup-v3|candle-correction-lineage-v1", MbdcObservationDecoder.digest(manifest), settings.quoteHistory(), settings.dedupRetention().toMillis(),
                settings.sourceTopics().stream().sorted().toList())));
        if (cutsEnabled) fingerprint = MbdcObservationDecoder.digest((fingerprint + "|chain-cuts-v7|" + causalEnabled
                + "|" + CutIdentity.hash(solver.numericalPolicy()))
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if (refreshEnabled) {
            if (!cutsEnabled || !causalEnabled) throw new IllegalArgumentException("Reference refresh requires causal cuts");
            fingerprint = CutIdentity.hash(fingerprint, "managed-reference-v1", rateSeries);
        }
        if (candleEvidenceEnabled) {
            if (!cutsEnabled) throw new IllegalArgumentException("Candle evidence requires shadow cuts");
            fingerprint = CutIdentity.hash(fingerprint, "bounded-candle-evidence-v1");
        }
        var builder = new ShadowTopology(json, references, routing, topics, Clock.systemUTC(), metrics,
                fingerprint, settings.quoteHistory(), settings.dedupRetention());
        var sourceTopics = settings.sourceTopics().toArray(String[]::new);
        var additional = cutsEnabled ? ShadowTopology.CutTopics.from(settings.namespace(), config.epoch()) : null;
        if (additional != null) registerScopes(jdbc, settings.namespace(), additional.observations(), config, refreshEnabled);
        Topology topology = cutsEnabled ? builder.buildCuts(additional, new ChainCutCoordinator(new AlignedOptionValuation(solver),
                        config.ivHistory() == null ? LiveIvHistory.DEFAULT : config.ivHistory()),
                config.autoCuts() == null ? List.of() : config.autoCuts(),
                config.volatilityWindows() == null ? List.of() : config.volatilityWindows(), causalEnabled, candleEvidenceEnabled, sourceTopics)
                : builder.build(sourceTopics);
        var owned = new java.util.ArrayList<>(additional == null ? List.<String>of() : additional.all());
        if (candleEvidenceEnabled) owned.add(owned.size() - 1, additional.candleEvidence());
        return new ShadowRuntime(settings, routing, topics, topology, metrics, owned,
                config.topicIds() == null ? Map.of() : config.topicIds(), config);
    }

    static void registerScopes(JdbcTemplate jdbc, String namespace, String topic, Deployment deployment, boolean managed) {
        var configured = managed && deployment.autoCuts() != null
                ? deployment.autoCuts().stream().map(ShadowReferenceRefresh::scopeName).collect(java.util.stream.Collectors.toSet())
                : java.util.Set.<String>of();
        var scopes = deployment.references().entries().stream()
                .filter(entry -> entry.binding().product() == CanonicalObservation.Product.OPTION)
                .map(entry -> {
                    var binding = entry.binding();
                    return binding.underlyingId() + "/" + binding.exchange() + "/" + binding.segment() + "/" + entry.expiresAt();
                }).distinct().sorted().toList();
        var rows = scopes.stream().map(scope -> new Object[]{namespace, scope, topic + "|" + scope,
                configured.contains(scope) ? "MANAGED" : "UNMANAGED"}).toList();
        jdbc.batchUpdate("""
                INSERT INTO shadow_scope_authority(namespace, logical_scope, projected_scope, reference_mode)
                VALUES (?, ?, ?, ?) ON CONFLICT (namespace, logical_scope) DO NOTHING
                """, rows);
    }
}
