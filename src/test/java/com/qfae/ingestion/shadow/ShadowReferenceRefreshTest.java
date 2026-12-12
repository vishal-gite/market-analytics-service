package com.qfae.ingestion.shadow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Map;
import java.util.UUID;
import java.util.List;
import java.nio.file.Path;
import java.nio.file.Files;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.streams.Topology;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class ShadowReferenceRefreshTest {
    private static final Instant CUT = Instant.parse("2026-11-21T06:00:00Z");
    private static final Duration MAX_AGE = Duration.ofDays(3);
    @TempDir Path directory;

    @Test
    void rateRequiresDecimalOrPercentageAndEvidencedContinuousConvention() throws Exception {
        assertThat(evidence(rate(4, "6.5")).rate().continuous(CUT, "fixture", MAX_AGE)).isEqualTo(.065);
        assertThatThrownBy(() -> evidence(rate(4, "6.5").replace("CONTINUOUSLY_COMPOUNDED", "DISCOUNT_YIELD"))
                .rate().continuous(CUT, "fixture", MAX_AGE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> evidence(rate(4, "6.5")).rate()
                .continuous(CUT.minusSeconds(86_400), "fixture", MAX_AGE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> evidence(rate(4, "6.5")).rate()
                .continuous(CUT.plus(MAX_AGE), "fixture", MAX_AGE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsStaleOrContradictoryRateEvenWithUnchangedCoverage() throws Exception {
        var first = evidence(rate(4, "6.5"));
        assertThat(ShadowReferenceRefresh.follows(first, evidence(rate(4, "6.5")))).isTrue();
        assertThat(ShadowReferenceRefresh.follows(first, evidence(rate(5, "6.6")))).isTrue();
        assertThat(ShadowReferenceRefresh.follows(first, evidence(rate(4, "6.6")))).isFalse();
        assertThat(ShadowReferenceRefresh.follows(first, evidence(rate(3, "6.7")))).isFalse();
    }

    @Test
    void coordinatedReferenceCutsShareCanonicalVenueAndCadence() {
        var underlying = UUID.randomUUID();
        var carry = new ChainCut.Carry(.05, .01, "rate", "yield", CUT, CUT.plusSeconds(3600), CUT);
        var one = new ChainCut.Automatic(underlying, "NSE", "NFO", CUT.plusSeconds(600), carry, null, 2);
        var two = new ChainCut.Automatic(underlying, "NSE", "NFO", CUT.plusSeconds(900), carry, null, 2);
        var foreign = new ChainCut.Automatic(UUID.randomUUID(), "NSE", "NFO", CUT.plusSeconds(900), carry, null, 2);
        var otherCadence = new ChainCut.Automatic(underlying, "NSE", "NFO", CUT.plusSeconds(900), carry, null, 3);
        assertThat(ShadowReferenceRefresh.sameCohort(one, two)).isTrue();
        assertThat(ShadowReferenceRefresh.sameCohort(one, foreign)).isFalse();
        assertThat(ShadowReferenceRefresh.sameCohort(one, otherCadence)).isFalse();
    }

    @Test
    @EnabledIfSystemProperty(named = "qfae.chain.projection-test", matches = "true")
    void authenticatedReferenceRefreshPersistsAuthorityAndSchedulesScope() throws Exception {
        String url = System.getProperty("qfae.chain.jdbc-url", "");
        assertThat(url).matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test");
        var root = new JdbcTemplate(new DriverManagerDataSource(url, "postgres", ""));
        String schema = "reference_" + UUID.randomUUID().toString().replace("-", "");
        root.execute("CREATE SCHEMA " + schema);
        var jdbc = new JdbcTemplate(new DriverManagerDataSource(url + "?currentSchema=" + schema, "postgres", ""));
        for (String migration : List.of("V7__shadow_chain_observations.sql", "V8__shadow_chain_supersession.sql",
                "V9__shadow_chain_revision_views.sql", "V10__shadow_chain_as_of_reads.sql",
                "V12__immutable_shadow_contract_observations.sql", "V13__shadow_current_contract_expiry.sql",
                "V14__shadow_reference_authority.sql", "V16__shadow_scope_authority.sql",
                "V17__shadow_reference_correction_work.sql", "V18__historical_rate_revision_lookup.sql")) {
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration", migration)));
        }
        var underlying = UUID.randomUUID();
        var option = UUID.randomUUID();
        var marketZone = ZoneId.of("Asia/Kolkata");
        Instant now = Instant.now();
        var date = now.atZone(marketZone).toLocalDate().plusDays(1);
        Instant expiry = date.atTime(15, 30).atZone(marketZone).toInstant();
        var binding = new CanonicalObservation.Binding(option, underlying, "kite", 201, "NSE", "NFO",
                "FIXTURE", CanonicalObservation.Product.OPTION, date, BigDecimal.TEN,
                CanonicalObservation.Side.CE, new BigDecimal("0.05"), 25, "fixture");
        var manifest = new ReferenceSnapshot.Manifest("test", List.of(new ReferenceSnapshot.Entry(
                binding, now.minusSeconds(3600), null, now.minusSeconds(3600), expiry)), List.of());
        var assumption = new ChainCut.Carry(0, 0, "unused", "fixture-yield", now.minusSeconds(3600), expiry, now.minusSeconds(3600));
        var scope = new ChainCut.Automatic(underlying, "NSE", "NFO", expiry, assumption, null, 2);
        var deployment = new ShadowConfiguration.Deployment("reference", 1, BigDecimal.ONE, List.of(), manifest,
                Map.of(), List.of(scope), List.of(), null);
        Path manifestFile = directory.resolve("deployment.json");
        var json = ShadowFoundationTest.JSON;
        json.writeValue(manifestFile.toFile(), deployment);
        var revision = new AtomicInteger(1);
        var newerObservation = new AtomicBoolean(false);
        var down = new AtomicBoolean(false);
        var authenticated = new AtomicInteger();
        var server = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/", exchange -> {
            if ("Bearer synthetic-reference-fixture".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                authenticated.incrementAndGet();
            }
            String path = exchange.getRequestURI().getPath();
            var response = json.createObjectNode();
            if (path.contains("/risk-free-rate/")) {
                boolean current = newerObservation.get() && !path.contains("/observations/");
                var selectedDate = date.minusDays(current ? 1 : 2).toString();
                var reading = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(current ? rate(1, "7.1")
                        : rate(revision.get(), "6." + revision.get()));
                reading.put("availabilityTimestamp", now.minusSeconds(1800).toString())
                        .put("observationDate", selectedDate).put("effectiveDate", selectedDate);
                response.put("availabilityStatus", "AVAILABLE").set("observation", reading);
            } else if (path.contains("/calendar/")) {
                response.put("date", date.toString()).put("segment", "NSE_FNO").put("isTradingDay", true).put("tradingEnd", "15:30");
            } else {
                response.put("canonicalInstrumentId", option.toString()).put("provider", "KITE")
                        .put("providerInstrumentId", "201").put("tradingStatus", "ACTIVE").put("lotSize", 25)
                        .put("tickSize", new BigDecimal("0.05")).put("recordVersion", 1)
                        .put("effectiveFrom", now.minusSeconds(3600).toString())
                        .put("sourceObservedAt", now.minusSeconds(3600).toString());
            }
            var bytes = json.writeValueAsBytes(path.endsWith("/observed-batch") ? List.of(response) : response);
            exchange.sendResponseHeaders(down.get() ? 503 : 200, bytes.length);
            try (var body = exchange.getResponseBody()) { body.write(bytes); }
        });
        server.start();
        var cutTopics = ShadowTopology.CutTopics.from("qfae-shadow-test", deployment.epoch());
        ShadowConfiguration.registerScopes(jdbc, "qfae-shadow-test", cutTopics.observations(), deployment, true);
        var broker = new EmbeddedKafkaKraftBroker(1, 1, cutTopics.admissions());
        broker.brokerProperty("auto.create.topics.enable", "false");
        try {
            ShadowFoundationTest.startIsolatedBroker(broker);
            var settings = new ShadowConfiguration.Settings(broker.getBrokersAsString(), "qfae-shadow-test",
                    manifestFile, directory, true, 1, 8, Duration.ofMinutes(1), 64 * 1024 * 1024,
                    List.of("marketdata.ticks.normalized"));
            var meter = new SimpleMeterRegistry();
            try (var refresh = new ShadowReferenceRefresh(new ShadowRuntime(settings, ShadowFoundationTest.routing(1),
                         ShadowTopology.Topics.from(settings.namespace(), deployment.epoch()), new Topology(), meter,
                         cutTopics.all(), Map.of(), deployment),
                         json, jdbc, meter, "http://127.0.0.1:" + server.getAddress().getPort(),
                         "synthetic-reference-fixture", "fixture", Duration.ofMinutes(2), 15_000, MAX_AGE);
                 var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", broker.getBrokersAsString(),
                         "group.id", "reference-test", "isolation.level", "read_committed"),
                         new StringDeserializer(), new ByteArrayDeserializer())) {
                var partition = new TopicPartition(cutTopics.admissions(), 0);
                reader.assign(List.of(partition));
                reader.seekToBeginning(List.of(partition));
                refresh.refresh();
                var first = json.readValue(reader.poll(Duration.ofSeconds(6)).iterator().next().value(), ChainCut.class);
                assertThat(first.underlying()).isEqualTo(underlying);
                assertThat(first.carry().rate()).isEqualTo(.061);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_evidence", Integer.class)).isEqualTo(1);
                refresh.refresh();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_evidence", Integer.class)).isEqualTo(1);
                revision.set(2);
                refresh.refresh();
                var replacement = json.readValue(reader.poll(Duration.ofSeconds(6)).iterator().next().value(), ChainCut.class);
                assertThat(replacement.carry().rate()).isEqualTo(.062);
                assertThat(replacement.carry().rateRef()).isNotEqualTo(first.carry().rateRef());
                assertThat(refresh.bind(first)).isNull();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_withdrawal WHERE published_at IS NULL",
                        Integer.class)).isEqualTo(1);
                broker.addTopics(cutTopics.lifecycle());
                refresh.refresh();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_withdrawal WHERE published_at IS NULL",
                        Integer.class)).isEqualTo(1);
                broker.addTopics(cutTopics.work());
                var workPartition = new TopicPartition(cutTopics.work(), 0);
                reader.assign(List.of(workPartition));
                reader.seekToBeginning(List.of(workPartition));
                jdbc.update("UPDATE shadow_reference_withdrawal SET retry_at = now()");
                down.set(true);
                refresh.refresh();
                assertThat(jdbc.queryForObject("SELECT status FROM shadow_reference_head", String.class))
                        .isEqualTo("REFERENCE_UNAVAILABLE");
                assertThat(refresh.bind(replacement)).isNull();
                var queued = reader.poll(Duration.ofSeconds(6)).iterator().next();
                assertThat(queued.key()).isEqualTo(first.scope());
                assertThat(queued.headers().lastHeader(ChainCutCoordinator.REFERENCE_REVISION_HEADER)).isNotNull();
                var correction = json.readValue(queued.value(), ChainCutCoordinator.ReferenceRevision.class);
                assertThat(correction.previousRateReference()).isEqualTo(first.carry().rateRef());
                assertThat(correction.replacement()).isEqualTo(replacement.carry());
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_evidence", Integer.class)).isEqualTo(2);
                refresh.refresh();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_withdrawal WHERE published_at IS NOT NULL",
                        Integer.class)).isEqualTo(2);
                assertThat(authenticated.get()).isEqualTo(14);

                down.set(false);
                newerObservation.set(true);
                refresh.refresh();
                var latestRef = jdbc.queryForObject("SELECT evidence_id FROM shadow_reference_head", String.class);
                revision.set(3);
                refresh.refresh();
                refresh.refresh();
                assertThat(jdbc.queryForObject("SELECT evidence_id FROM shadow_reference_head", String.class)).isEqualTo(latestRef);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_evidence", Integer.class)).isEqualTo(4);
                var late = json.readValue(reader.poll(Duration.ofSeconds(6)).iterator().next().value(),
                        ChainCutCoordinator.ReferenceRevision.class);
                assertThat(late.historicalContracts()).containsExactly(option);
                assertThat(late.previousRateReference()).isEqualTo(replacement.carry().rateRef());
                assertThat(late.replacement().rate()).isEqualTo(.063);
                assertThat(late.replacement().ivHistoryReference()).isEqualTo(late.previousHistoryReference());
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_reference_withdrawal WHERE correction IS NOT NULL", Integer.class))
                        .isEqualTo(2);
            } finally {
                meter.close();
            }
        } finally {
            server.stop(0);
            broker.destroy();
        }
    }

    private static ShadowReferenceRefresh.Evidence evidence(String rate) throws Exception {
        var json = ShadowFoundationTest.JSON;
        return new ShadowReferenceRefresh.Evidence(json.readValue(rate, ShadowReferenceRefresh.Rate.class),
                List.of(), json.createObjectNode(), null);
    }

    private static String rate(int revision, String percent) {
        return """
                {
                  "seriesId":"fixture", "currency":"INR", "sourceOrganization":"fixture",
                  "observationDate":"2026-11-20", "effectiveDate":"2026-11-20",
                  "availabilityTimestamp":"2026-11-20T07:00:00Z", "observedRate":%s,
                  "rateUnits":"PERCENT_PER_ANNUM", "quotingConvention":"CONTINUOUSLY_COMPOUNDED",
                  "validationStatus":"VALID", "revision":%d, "retrievalTimestamp":"2026-11-20T07:01:00Z"
                }
                """.formatted(new BigDecimal(percent), revision);
    }
}
