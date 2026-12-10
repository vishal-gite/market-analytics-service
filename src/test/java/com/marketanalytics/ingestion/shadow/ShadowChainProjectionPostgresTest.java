package com.marketanalytics.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "s2.chain.projection-test", matches = "true")
class ShadowChainProjectionPostgresTest {
    @Test
    void migrationPreservesIdenticalRetriesAndRejectsStaleLatestAndConflictingIdentity() throws Exception {
        var url = System.getProperty("s2.chain.jdbc-url", "");
        assertTrue(url.matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test"));
        var source = new SingleConnectionDataSource(url, "postgres", "", true);
        try {
            var jdbc = new JdbcTemplate(source);
            assertEquals("qfae_chain_test", jdbc.queryForObject("SELECT current_database()", String.class));
            String schema = "qfae_v7_" + UUID.randomUUID().toString().replace("-", "");
            jdbc.execute("CREATE SCHEMA " + schema);
            jdbc.execute("SET search_path TO " + schema + ", pg_catalog");
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V7__shadow_chain_observations.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V8__shadow_chain_supersession.sql")));
            var transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
            var topic = "s2-shadow-fixture.v1.epoch.v2-chain";
            var instrument = new UUID(0, 1);
            var expires = Instant.parse("2027-02-10T10:00:00Z");
            String scope = instrument + "/NSE/TEST/" + expires;
            Instant cut = Instant.parse("2027-01-10T04:00:00.000000700Z");
            var latest = new UUID(1, 1);
            var older = new UUID(1, 2);
            String current = envelope(latest, instrument, expires, cut, cut.plusSeconds(1));
            String delayed = envelope(older, instrument, expires, cut.minusNanos(200), cut.plusSeconds(2));
            transaction.executeWithoutResult(status -> {
                ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope, current);
                ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope,
                        envelope(latest, instrument, expires, cut, cut.plusSeconds(3)));
                ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope, delayed);
            });
            assertEquals(2, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class));
            assertEquals(latest, jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest", UUID.class));
            var replacement = new UUID(1, 3);
            var corrected = (com.fasterxml.jackson.databind.node.ObjectNode) ShadowFoundationTest.JSON.readTree(
                    envelope(replacement, instrument, expires, cut, cut.plusSeconds(5)));
            corrected.put("supersedesEventId", latest.toString());
            transaction.executeWithoutResult(status -> {
                ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope, corrected.toString());
                ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope, current);
            });
            assertEquals(replacement, jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest", UUID.class));
            assertEquals(3, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class));
            assertThrows(IllegalStateException.class, () -> transaction.executeWithoutResult(status ->
                    ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope,
                            envelope(latest, instrument, expires, cut.plusSeconds(1), cut.plusSeconds(2)))));
            assertEquals(3, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class));
        } finally {
            source.destroy();
        }
    }

    private static String envelope(UUID event, UUID instrument, Instant expiry, Instant cut, Instant calculatedAt) {
        var node = ShadowFoundationTest.JSON.createObjectNode().put("schemaVersion", 2).put("eventType", "CHAIN_ANALYTICS")
                .put("eventId", event.toString()).put("revisionId", event.toString()).put("authority", "SHADOW")
                .put("logicalKey", "fixture-key").put("calculationConfigHash", "fixture-config")
                .put("cutoffAt", cut.toString()).put("knowledgeCut", cut.toString()).put("calculatedAt", calculatedAt.toString());
        node.putObject("payload").put("underlying", instrument.toString()).put("exchange", "NSE").put("segment", "TEST")
                .put("expiry", expiry.toString());
        return node.toString();
    }
}
