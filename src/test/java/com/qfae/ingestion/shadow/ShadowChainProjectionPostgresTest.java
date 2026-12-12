package com.qfae.ingestion.shadow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "qfae.chain.projection-test", matches = "true")
class ShadowChainProjectionPostgresTest {
    @Test
    void migrationPreservesIdenticalRetriesAndRejectsStaleLatestAndConflictingIdentity() throws Exception {
        var url = System.getProperty("qfae.chain.jdbc-url", "");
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
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V9__shadow_chain_revision_views.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V10__shadow_chain_as_of_reads.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V11__shadow_exact_cut_term_structure.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V12__immutable_shadow_contract_observations.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V13__shadow_current_contract_expiry.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V14__shadow_reference_authority.sql")));
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V15__shadow_current_term_structure.sql")));
            var transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
            var topic = "qfae-shadow-fixture.v1.epoch.v2-chain";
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
            assertEquals(replacement, jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest_revision", UUID.class));
            jdbc.update("UPDATE shadow_chain_observation SET payload = jsonb_set(payload, '{eligibleForPointInTime}', 'true') WHERE event_id = ?", replacement);
            assertEquals(replacement, jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest_eligible", UUID.class));
            var unavailable = new UUID(1, 4);
            var newer = (com.fasterxml.jackson.databind.node.ObjectNode) ShadowFoundationTest.JSON.readTree(
                    envelope(unavailable, instrument, expires, cut.plusSeconds(1), cut.plusSeconds(6)));
            newer.putNull("payload");
            transaction.executeWithoutResult(status -> ShadowChainProjection.materialize(
                    jdbc, ShadowFoundationTest.JSON, topic, scope, newer.toString()));
            assertEquals(unavailable, jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest_revision", UUID.class));
            assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_latest_eligible", Integer.class));
            String asOf = "SELECT event_id FROM shadow_chain_as_of(?, ?, ?, ?, ?, ?)";
            assertEquals(replacement, jdbc.queryForObject(asOf, UUID.class, topic + "|" + scope, "fixture-config",
                    cut.plusSeconds(1).getEpochSecond(), cut.getNano(), cut.getEpochSecond(), cut.getNano()));
            assertEquals(unavailable, jdbc.queryForObject(asOf, UUID.class, topic + "|" + scope, "fixture-config",
                    cut.plusSeconds(1).getEpochSecond(), cut.getNano(), cut.plusSeconds(1).getEpochSecond(), cut.getNano()));
            assertEquals("UNAVAILABLE", jdbc.queryForObject("SELECT status FROM shadow_contract_as_of(?, ?, ?, ?, ?, ?, ?)",
                    String.class, topic + "|" + scope, "fixture-config", instrument,
                    cut.plusSeconds(1).getEpochSecond(), cut.getNano(), cut.plusSeconds(1).getEpochSecond(), cut.getNano()));
            assertTrue(jdbc.queryForList(asOf, UUID.class, topic + "|" + scope, "different-policy",
                    cut.plusSeconds(1).getEpochSecond(), cut.getNano(), cut.getEpochSecond(), cut.getNano()).isEmpty());
            var orphan = (com.fasterxml.jackson.databind.node.ObjectNode) ShadowFoundationTest.JSON.readTree(
                    envelope(new UUID(1, 5), instrument, expires, cut, cut.plusSeconds(6)));
            orphan.put("supersedesEventId", new UUID(9, 9).toString());
            assertThrows(IllegalStateException.class, () -> transaction.executeWithoutResult(status ->
                    ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope, orphan.toString())));
            assertThrows(IllegalStateException.class, () -> transaction.executeWithoutResult(status ->
                    ShadowChainProjection.materialize(jdbc, ShadowFoundationTest.JSON, topic, scope,
                            envelope(latest, instrument, expires, cut.plusSeconds(1), cut.plusSeconds(2)))));
            assertEquals(4, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class));
            verifyImmutableContractProjection(jdbc, transaction, topic, scope, instrument, expires, cut, corrected, newer);
            int benchmark = Integer.getInteger("qfae.chain.projection-benchmark-count", 0);
            if (benchmark != 0) measureProjection(jdbc, transaction, topic, scope, instrument, expires, cut, benchmark);
            verifyTermStructure(jdbc, topic.replace(".v2-chain", "-term.v2-chain"), instrument, cut, expires);
            verifyLaterKnowledgeWithdrawal(jdbc, transaction, topic, cut, expires);
        } finally {
            source.destroy();
        }
    }

    private static void verifyLaterKnowledgeWithdrawal(JdbcTemplate jdbc, TransactionTemplate transaction, String topic,
                                                        Instant marketCut, Instant expiry) throws Exception {
        var json = ShadowFoundationTest.JSON;
        var instrument = new UUID(10, 10);
        String scope = instrument + "/NSE/TEST/" + expiry;
        var predecessor = new UUID(10, 11);
        var sameMarket = json.readTree(envelope(predecessor, instrument, expiry, marketCut, marketCut.plusSeconds(1)));
        ((com.fasterxml.jackson.databind.node.ObjectNode) sameMarket).put("topologyEpoch", "epoch");
        var laterKnowledge = marketCut.plusSeconds(2);
        var invalidated = new UUID(10, 12);
        var next = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(
                envelope(invalidated, instrument, expiry, marketCut, laterKnowledge.plusSeconds(1)));
        next.put("topologyEpoch", "epoch").put("knowledgeCut", laterKnowledge.toString()).putNull("payload");
        next.put("logicalKey", "same-market-later-knowledge").put("supersedesEventId", predecessor.toString());
        next.set("revisionAuthority", json.valueToTree(new ChainCut.RevisionAuthority(predecessor,
                CutIdentity.hash("invalidated-input"), laterKnowledge, ChainCut.RevisionAction.WITHDRAW)));
        transaction.executeWithoutResult(status -> {
            ShadowChainProjection.materialize(jdbc, json, topic, scope, sameMarket.toString());
            ShadowChainProjection.materialize(jdbc, json, topic, scope, next.toString());
            ShadowChainProjection.materialize(jdbc, json, topic, scope, next.toString());
        });
        String query = "SELECT event_id FROM shadow_chain_as_of(?, ?, ?, ?, ?, ?)";
        assertEquals(predecessor, jdbc.queryForObject(query, UUID.class, topic + "|" + scope, "fixture-config",
                marketCut.getEpochSecond(), marketCut.getNano(), marketCut.getEpochSecond(), marketCut.getNano()));
        assertEquals(invalidated, jdbc.queryForObject(query, UUID.class, topic + "|" + scope, "fixture-config",
                marketCut.getEpochSecond(), marketCut.getNano(), laterKnowledge.getEpochSecond(), laterKnowledge.getNano()));
    }

    private static void verifyImmutableContractProjection(JdbcTemplate jdbc, TransactionTemplate transaction, String topic,
            String scope, UUID instrument, Instant expiry, Instant market, com.fasterxml.jackson.databind.node.ObjectNode first,
            com.fasterxml.jackson.databind.node.ObjectNode second) throws Exception {
        var json = ShadowFoundationTest.JSON;
        String contractTopic = topic.replace(".v2-chain", ".v2-contract");
        var carry = new ChainCut.Carry(0, 0, "rate", "yield", market.minusSeconds(1), expiry, market.minusSeconds(1));
        var cut = new ChainCut("epoch", instrument, "NSE", "TEST", expiry, market, market, market.plusSeconds(20), "fixture", carry);
        var original = ContractCutObservation.from(json.treeToValue(first, ChainCutAnalytics.Envelope.class),
                cut, instrument, null, contractTopic, null, null);
        var revised = ContractCutObservation.from(json.treeToValue(second, ChainCutAnalytics.Envelope.class),
                cut, instrument, null, contractTopic, null, null);
        String originalJson = json.writeValueAsString(original);
        String revisedJson = json.writeValueAsString(revised);
        transaction.executeWithoutResult(status -> {
            ShadowChainProjection.materializeContract(jdbc, json, contractTopic, 0, 0, instrument.toString(), originalJson);
            ShadowChainProjection.materializeContract(jdbc, json, contractTopic, 0, 1, instrument.toString(), revisedJson);
            ShadowChainProjection.materializeContract(jdbc, json, contractTopic, 0, 2, instrument.toString(), originalJson);
        });
        String prefix = "SELECT event_id FROM shadow_contract_at_observed_prefix(?, ?, ?, ?, ?, ?)";
        String readScope = topic + "|" + scope;
        assertTrue(jdbc.queryForList(prefix, UUID.class, readScope, contractTopic, 0, null, instrument, "fixture-config").isEmpty());
        assertTrue(jdbc.queryForList(prefix, UUID.class, readScope, contractTopic, 0, 4L, instrument, "fixture-config").isEmpty());
        assertEquals(original.eventId(), jdbc.queryForObject(prefix, UUID.class, readScope, contractTopic, 0, 1, instrument, "fixture-config"));
        assertEquals(revised.eventId(), jdbc.queryForObject(prefix, UUID.class, readScope, contractTopic, 0, 2, instrument, "fixture-config"));
        assertEquals(revised.eventId(), jdbc.queryForObject("SELECT event_id FROM shadow_immutable_contract_as_of(?, ?, ?, ?, ?, ?, ?)",
                UUID.class, topic + "|" + scope, "fixture-config", instrument, market.plusSeconds(1).getEpochSecond(), market.getNano(),
                market.plusSeconds(1).getEpochSecond(), market.getNano()));
        var conflict = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(originalJson);
        conflict.put("status", "TAMPERED");
        assertThrows(IllegalStateException.class, () -> transaction.executeWithoutResult(status ->
                ShadowChainProjection.materializeContract(jdbc, json, contractTopic, 0, 13, instrument.toString(), conflict.toString())));
        assertEquals(2, jdbc.queryForObject("SELECT count(*) FROM shadow_contract_observation", Integer.class));
        assertEquals(2, ShadowChainProjection.projectionResumeOffset(jdbc, contractTopic, 0, 0, 2L));
        assertEquals(0, ShadowChainProjection.projectionResumeOffset(jdbc, contractTopic, 1, 0, null));
        assertThrows(IllegalStateException.class, () -> ShadowChainProjection.projectionResumeOffset(jdbc, contractTopic, 0, 3, 2L));
        assertThrows(IllegalStateException.class, () -> ShadowChainProjection.projectionResumeOffset(jdbc, contractTopic, 0, 0, null));
    }

    private static void verifyTermStructure(JdbcTemplate jdbc, String topic, UUID instrument, Instant cut, Instant expiry) throws Exception {
        String[] scopes = new String[3];
        for (int i = 0; i < scopes.length; i++) {
            var maturity = expiry.plusSeconds(i * 7 * 86400L);
            scopes[i] = topic + "|" + instrument + "/NSE/TEST/" + maturity;
            var id = new UUID(3, i + 1);
            var event = (com.fasterxml.jackson.databind.node.ObjectNode) ShadowFoundationTest.JSON.readTree(
                    envelope(id, instrument, maturity, cut, cut.plusSeconds(10)));
            event.put("eligibleForPointInTime", true).put("referenceSnapshotId", "generation").put("formulaVersion", "fixture")
                    .put("topologyEpoch", "epoch").putObject("carryEvidence")
                    .put("rateRef", "fixture-rate").put("yieldRef", "fixture-yield").put("yield", 0);
            var payload = (com.fasterxml.jackson.databind.node.ObjectNode) event.get("payload");
            payload.putObject("spotContext").put("observationId", "shared-spot");
            payload.putObject("localAtm").put("volatility", java.math.BigDecimal.valueOf(20 + i * 5, 2))
                    .put("variance", java.math.BigDecimal.valueOf(24 + i, 4)).put("origin", "INTERPOLATED");
            jdbc.update("""
                    INSERT INTO shadow_chain_observation (event_id, scope, market_second, market_nano, knowledge_second,
                    knowledge_nano, payload) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS jsonb))
                    """, id, scopes[i], cut.getEpochSecond(), cut.getNano(), cut.getEpochSecond(), cut.getNano(), event.toString());
        }
        String query = "SELECT adjacent_iv_difference FROM shadow_exact_cut_term_structure(?, ?, ?, ?, ?, ?)";
        assertEquals(java.util.Arrays.asList(null, new java.math.BigDecimal("0.05"), new java.math.BigDecimal("0.05")),
                jdbc.queryForList(query, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(), cut.getNano(),
                        cut.getEpochSecond(), cut.getNano()));
        assertTrue(jdbc.queryForList(query, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(), cut.getNano(),
                cut.plusSeconds(1).getEpochSecond(), cut.getNano()).isEmpty());
        jdbc.update("UPDATE shadow_chain_observation SET payload = jsonb_set(payload, '{carryEvidence,rateRef}', '\"other-tenor\"') WHERE event_id = ?",
                new UUID(3, 3));
        String live = "SELECT adjacent_iv_difference FROM shadow_current_exact_cut_term_structure(?, ?, ?, ?, ?, ?)";
        assertEquals(3, jdbc.queryForList(live, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(),
                cut.getNano(), cut.getEpochSecond(), cut.getNano()).size());
        jdbc.update("INSERT INTO shadow_reference_head(scope, status) VALUES (?, 'REFERENCE_UNAVAILABLE')", scopes[2]);
        assertTrue(jdbc.queryForList(live, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(),
                cut.getNano(), cut.getEpochSecond(), cut.getNano()).isEmpty());

        var correctedAt = cut.plusSeconds(1);
        var predecessor = new UUID(3, 3);
        var corrected = new UUID(3, 4);
        jdbc.update("""
                INSERT INTO shadow_reference_evidence(scope, evidence_id, content_id, acquired_at, evidence)
                VALUES (?, 'corrected-tenor', 'corrected-content', statement_timestamp(), '{}'::jsonb)
                """, scopes[2]);
        jdbc.update("""
                UPDATE shadow_reference_head SET evidence_id = 'corrected-tenor', status = 'AVAILABLE',
                    valid_until = statement_timestamp() + interval '1 minute' WHERE scope = ?
                """, scopes[2]);
        jdbc.update("""
                INSERT INTO shadow_chain_observation(event_id, scope, market_second, market_nano, knowledge_second,
                    knowledge_nano, supersedes_event_id, payload)
                SELECT ?, scope, market_second, market_nano, ?, ?, event_id,
                    jsonb_set(payload, '{carryEvidence,rateRef}', '"mbdc:corrected-tenor"')
                FROM shadow_chain_observation WHERE event_id = ?
                """, corrected, correctedAt.getEpochSecond(), correctedAt.getNano(), predecessor);
        assertTrue(jdbc.queryForList("SELECT event_id FROM shadow_chain_latest_eligible WHERE scope = ANY(?)", UUID.class,
                (Object) scopes).containsAll(List.of(new UUID(3, 1), new UUID(3, 2), corrected)));
        assertTrue(jdbc.queryForList(live, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(),
                cut.getNano(), correctedAt.getEpochSecond(), correctedAt.getNano()).isEmpty());
        assertEquals(2, jdbc.queryForList(live, java.math.BigDecimal.class, java.util.Arrays.copyOf(scopes, 2),
                "fixture-config", cut.getEpochSecond(), cut.getNano(), cut.getEpochSecond(), cut.getNano()).size());
        jdbc.update("UPDATE shadow_chain_observation SET payload = jsonb_set(payload, '{referenceSnapshotId}', '\"other\"') WHERE event_id = ?",
                new UUID(3, 3));
        assertTrue(jdbc.queryForList(query, java.math.BigDecimal.class, scopes, "fixture-config", cut.getEpochSecond(), cut.getNano(),
                cut.getEpochSecond(), cut.getNano()).isEmpty());
    }

    private static void measureProjection(JdbcTemplate jdbc, TransactionTemplate transaction, String topic, String scope,
                                          UUID instrument, Instant expiry, Instant base, int count) {
        assertTrue(count >= 100 && count <= 10_000);
        var payloads = new String[count + 64];
        for (int i = 0; i < payloads.length; i++) {
            var cut = base.plusSeconds(i + 10);
            payloads[i] = envelope(new UUID(2, i + 1), instrument, expiry, cut, cut);
        }
        for (int i = 0; i < 64; i++) {
            String payload = payloads[i];
            transaction.executeWithoutResult(tx -> ShadowChainProjection.materialize(
                    jdbc, ShadowFoundationTest.JSON, topic, scope, payload));
        }
        String walStart = jdbc.queryForObject("SELECT pg_current_wal_insert_lsn()::text", String.class);
        long[] samples = new long[count];
        long started = System.nanoTime();
        for (int i = 0; i < count; i++) {
            String payload = payloads[i + 64];
            long before = System.nanoTime();
            transaction.executeWithoutResult(tx -> ShadowChainProjection.materialize(
                    jdbc, ShadowFoundationTest.JSON, topic, scope, payload));
            samples[i] = System.nanoTime() - before;
        }
        long elapsed = System.nanoTime() - started;
        long wal = jdbc.queryForObject("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), CAST(? AS pg_lsn))", Long.class, walStart);
        assertEquals(count + 68, jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class));
        assertEquals(new UUID(2, payloads.length), jdbc.queryForObject("SELECT event_id FROM shadow_chain_latest", UUID.class));
        java.util.Arrays.sort(samples);
        System.out.printf(java.util.Locale.ROOT,
                "CHAIN_SQL count=%d commits_per_sec=%.1f p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f p99_9_ms=%.3f max_ms=%.3f wal_bytes=%d%n",
                count, count * 1e9 / elapsed, millis(samples, .5), millis(samples, .95), millis(samples, .99),
                millis(samples, .999), millis(samples, 1), wal);
    }

    private static double millis(long[] samples, double fraction) {
        return samples[(int) Math.ceil(samples.length * fraction) - 1] / 1e6;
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
