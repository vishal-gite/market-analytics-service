package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

class ShadowFoundationTest {
    static final Instant NOW = Instant.parse("2026-12-10T04:18:00Z");
    static final String TICKS = "marketdata.ticks.normalized";
    static final String CANDLES = "marketdata.candles.1m";
    static final String CORRECTED = "marketdata.candles.corrected";
    static final UUID SPOT = UUID.fromString("00000000-0000-4000-8000-000000000101");
    static final UUID CALL = UUID.fromString("00000000-0000-4000-8000-000000000201");
    static final UUID PUT = UUID.fromString("00000000-0000-4000-8000-000000000202");
    static final UUID OTHER = UUID.fromString("00000000-0000-4000-8000-000000000301");
    static final ObjectMapper JSON = ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
    static final Instant START = Instant.parse("2026-12-10T04:15:00Z");
    static final LocalDate EXPIRY = LocalDate.parse("2026-12-29");
    @TempDir Path state;

    @Test
    void frozenTickPreservesWireClocksNullableAndExactValues() throws IOException {
        var root = fixture("frozen-normalized-tick.json");
        var decoder = new MbdcObservationDecoder(JSON, references());
        var result = decode(decoder, root, SPOT.toString());
        var o = result.observation();
        assertThat(o.instrument().canonicalId()).isEqualTo(SPOT);
        assertThat(o.clocks().marketAt()).isEqualTo("2026-12-10T04:15:02Z");
        assertThat(o.clocks().lastTradeAt()).isEqualTo("2026-12-10T04:15:01Z");
        assertThat(o.clocks().upstreamPublishedAt().getNano()).isEqualTo(123456789);
        assertThat(o.clocks().providerAt()).isNull();
        assertThat(o.quality().historicallyKnown()).isFalse();
        var q = (Quote) o.body();
        assertThat(q.openInterest()).isNull();
        assertThat(q.averagePrice()).isEqualByComparingTo("101.025");
        assertThat(q.marketDepth().asks().getFirst().orderCount()).isEqualTo(3);

        var p = (ObjectNode) root.get("payload");
        p.put("timestampSource", "INGRESS_FALLBACK").putNull("lastTradedTimestamp").putNull("marketDepth");
        var fallback = decode(decoder, root, SPOT.toString()).observation();
        assertThat(fallback.clocks().marketAt()).isNull();
        assertThat(((Quote) fallback.body()).marketDepth()).isNull();
        assertThat(fallback.quality().reason()).isEqualTo(Reason.CLOCK_UNVERIFIED);

        ((ObjectNode) root.get("metadata")).put("schemaVersion", 99);
        assertThat(decode(decoder, root, SPOT.toString()).disposition().reason()).isEqualTo(Reason.SCHEMA_VERSION);
        ((ObjectNode) root.get("metadata")).put("schemaVersion", 1);
        p.put("openInterest", -1);
        assertThat(decode(decoder, root, SPOT.toString()).disposition().reason()).isEqualTo(Reason.MALFORMED);
    }

    @Test
    void identityUsesProviderEffectiveTimeAndKnownTime() throws IOException {
        var initial = entry(binding(SPOT, "kite", 101, Product.SPOT, null), START.minusSeconds(5), START.plusSeconds(30), START);
        var reused = entry(binding(CALL, "kite", 101, Product.OPTION, Side.CE), START.plusSeconds(30), null, START.plusSeconds(40));
        var other = entry(binding(OTHER, "dhan", 101, Product.SPOT, null), START, null, START);
        var snapshot = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("test", List.of(initial, reused, other), sessions()));
        assertThat(snapshot.resolve(null, "kite", 101, START.plusSeconds(29), NOW).binding().canonicalId()).isEqualTo(SPOT);
        assertThat(snapshot.resolve(null, "kite", 101, START.plusSeconds(31), START.plusSeconds(39)).reason()).isEqualTo(Reason.MISSING_REFERENCE);
        assertThat(snapshot.resolve(null, "kite", 101, START.plusSeconds(31), NOW).binding().canonicalId()).isEqualTo(CALL);
        assertThat(snapshot.resolve(null, "dhan", 101, START.plusSeconds(32), NOW).binding().canonicalId()).isEqualTo(OTHER);
        assertThat(snapshot.resolve(CALL, "dhan", 101, START.plusSeconds(32), NOW).reason()).isEqualTo(Reason.IDENTITY_CONFLICT);
        var expired = entry(binding(CALL, "kite", 101, Product.OPTION, Side.CE), START.plusSeconds(30), null, START);
        expired = new ReferenceSnapshot.Entry(expired.binding(), expired.effectiveFrom(), null, START, START.plusSeconds(35));
        var expiration = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("test", List.of(initial, expired), sessions()));
        assertThat(expiration.resolve(CALL, "kite", 101, START.plusSeconds(35), NOW).reason()).isEqualTo(Reason.EXPIRED);
        var root = fixture("frozen-normalized-tick.json");
        ((ObjectNode) root.get("metadata")).putNull("canonicalInstrumentId");
        var decoder = new MbdcObservationDecoder(JSON, snapshot);
        assertThat(decode(decoder, root, "kite:101").observation().instrument().canonicalId()).isEqualTo(SPOT);
        assertThat(decode(decoder, root, "dhan:101").disposition().reason()).isEqualTo(Reason.IDENTITY_CONFLICT);
    }

    @Test
    void candleRequiresOneReferenceAndSessionAcrossEntireBucket() throws IOException {
        var spot = entry(binding(SPOT, "kite", 101, Product.SPOT, null), START, null, START);
        var call = binding(CALL, "kite", 201, Product.OPTION, Side.CE);
        var firstHalf = entry(call, START, START.plusSeconds(25), START);
        var secondHalf = entry(call, START.plusSeconds(35), null, START);
        var bar = fixture("frozen-candle.json");
        var input = new MbdcObservationDecoder.Input(CANDLES, 0, 1, CALL.toString(), NOW.toEpochMilli());
        byte[] body = envelope("CANDLE_ONE_MINUTE", bar, bar, 0, null);
        var referencesWithGap = new ReferenceSnapshot(new ReferenceSnapshot.Manifest(
                "binding-gap", List.of(spot, firstHalf, secondHalf), sessions()));
        assertThat(new MbdcObservationDecoder(JSON, referencesWithGap).decode(input, body, NOW)
                .observation().quality().reason()).isEqualTo(Reason.MISSING_REFERENCE);

        var complete = entry(call, START, null, START);
        var split = List.of(
                new ReferenceSnapshot.Session("NSE", "TEST", START, START.plusSeconds(25), START),
                new ReferenceSnapshot.Session("NSE", "TEST", START.plusSeconds(35), NOW, START));
        var sessionsWithGap = new ReferenceSnapshot(new ReferenceSnapshot.Manifest(
                "session-gap", List.of(spot, complete), split));
        assertThat(new MbdcObservationDecoder(JSON, sessionsWithGap).decode(input, body, NOW)
                .observation().quality().reason()).isEqualTo(Reason.OUTSIDE_SESSION);
    }

    @Test
    void onlyAnAttestedCloseCanTruncateACandleAndFutureGenerationIsRejected() throws IOException {
        var spot = entry(binding(SPOT, "kite", 101, Product.SPOT, null), START, null, START);
        var call = entry(binding(CALL, "kite", 201, Product.OPTION, Side.CE), START, null, START);
        var close = START.plusSeconds(35);
        var shortened = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("short", List.of(spot, call),
                List.of(new ReferenceSnapshot.Session("NSE", "TEST", START, close, START))));
        var candle = fixture("frozen-candle.json").put("bucketEndTime", close.toString())
                .put("generatedAt", close.plusSeconds(1).toString());
        var input = new MbdcObservationDecoder.Input(CANDLES, 0, 1, CALL.toString(), NOW.toEpochMilli());
        var event = envelope("CANDLE_ONE_MINUTE", candle, candle, 0, null);
        assertThat(new MbdcObservationDecoder(JSON, shortened).decode(input, event, NOW)
                .observation().quality().reason()).isEqualTo(Reason.ACCEPTED);
        assertThat(new MbdcObservationDecoder(JSON, references()).decode(input, event, NOW)
                .observation().quality().reason()).isEqualTo(Reason.BAR_NOT_ELIGIBLE);
        candle.put("generatedAt", NOW.plusSeconds(20).toString());
        assertThat(new MbdcObservationDecoder(JSON, shortened).decode(input,
                envelope("CANDLE_ONE_MINUTE", candle, candle, 0, null), NOW).disposition().reason())
                .isEqualTo(Reason.MALFORMED);
    }

    @Test
    void correctionCannotPredateTheCandleItRevises() throws IOException {
        var original = fixture("frozen-candle.json").put("generatedAt", NOW.minusSeconds(12).toString());
        var revised = original.deepCopy().put("generatedAt", NOW.minusSeconds(30).toString());
        var input = new MbdcObservationDecoder.Input(CORRECTED, 0, 1, CALL.toString(), NOW.toEpochMilli());
        var decoder = new MbdcObservationDecoder(JSON, references());
        UUID correction = UUID.randomUUID();
        assertThat(decoder.decode(input, envelope("CANDLE_CORRECTED", original, revised, 2, correction), NOW)
                .disposition().reason()).isEqualTo(Reason.MALFORMED);
        revised.put("generatedAt", NOW.minusSeconds(6).toString());
        assertThat(decoder.decode(input, envelope("CANDLE_CORRECTED", original, revised, 2, correction), NOW)
                .observation().quality().reason()).isEqualTo(Reason.ACCEPTED);
    }

    @Test
    void alignmentRejectsStaleInputsAndSkewAndRespectsKnownCut() throws IOException {
        var decoder = new MbdcObservationDecoder(JSON, references());
        var root = fixture("frozen-normalized-tick.json");
        var first = decode(decoder, root, SPOT.toString()).observation();
        ((ObjectNode) root.get("metadata")).put("eventId", UUID.randomUUID().toString());
        ((ObjectNode) root.get("payload")).put("exchangeTimestamp", START.plusSeconds(8).toString());
        var second = decode(decoder, root, SPOT.toString()).observation();
        var history = new ShardHistory(List.of(second, first));
        var old = history.select(SPOT, START.plusSeconds(3), NOW, Duration.ofSeconds(2));
        var recent = history.select(SPOT, START.plusSeconds(9), NOW, Duration.ofSeconds(2));
        assertThat(old.observation()).isEqualTo(first);
        assertThat(recent.observation()).isEqualTo(second);
        assertThat(ShardHistory.align(old, recent, Duration.ofSeconds(1)).reason()).isEqualTo(Reason.EXCESSIVE_SKEW);
        assertThat(ShardHistory.alignOption(old, recent, Duration.ofSeconds(10)).reason())
                .isEqualTo(Reason.IDENTITY_CONFLICT);
        assertThat(history.select(SPOT, NOW, NOW, Duration.ofSeconds(1)).reason()).isEqualTo(Reason.STALE_INPUT);
        assertThat(history.select(SPOT, NOW, NOW.minusNanos(1), Duration.ofSeconds(1)).observation()).isNull();
    }

    @Test
    void placementPairsSidesAndRejectsInvalidPartitions() {
        var plan = routing(2);
        var call = binding(CALL, "kite", 201, Product.OPTION, Side.CE);
        var put = binding(PUT, "kite", 202, Product.OPTION, Side.PE);
        assertThat(plan.route(plan.optionShard(call))).isEqualTo(plan.route(plan.optionShard(put)));
        assertThat(plan.placements().values()).containsExactlyInAnyOrder(0, 1);
        assertThatThrownBy(() -> RoutingPlan.from("test", 1, BigDecimal.TEN,
                List.of(new RoutingPlan.Placement(plan.optionShard(call), 1)))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void repairedReferenceReplaysSameSourceAndRejectsMisroutedOption() throws IOException {
        var source = fixture("frozen-normalized-tick.json");
        ((ObjectNode) source.get("metadata")).put("canonicalInstrumentId", CALL.toString()).put("instrumentToken", 201);
        ((ObjectNode) source.get("payload")).put("instrumentToken", 201);
        byte[] original = JSON.writeValueAsBytes(source);
        var plan = routing(1);
        var unresolved = new ReferenceSnapshot(new ReferenceSnapshot.Manifest("unresolved",
                List.of(entry(binding(SPOT, "kite", 101, Product.SPOT, null), START, null, START)), sessions()));
        var keys = Serdes.String();
        var bytes = Serdes.ByteArray();
        var firstTopics = ShadowTopology.Topics.from("qfae-shadow-before", plan.epoch());
        try (var first = referenceReplayDriver(plan, firstTopics, unresolved, "before")) {
            first.createInputTopic(TICKS, keys.serializer(), bytes.serializer()).pipeInput(CALL.toString(), original, NOW);
            var record = first.createOutputTopic(firstTopics.rejected(), keys.deserializer(), bytes.deserializer()).readValue();
            var rejection = JSON.readValue(record, MbdcObservationDecoder.Disposition.class);
            assertThat(rejection.reason()).isEqualTo(Reason.MISSING_REFERENCE);
            assertThat(rejection.replayAfterReferenceRepair()).isTrue();
            assertThat(rejection.offset()).isZero();
        }
        var repairedTopics = ShadowTopology.Topics.from("qfae-shadow-repaired", plan.epoch());
        try (var repaired = referenceReplayDriver(plan, repairedTopics, references(), "repaired")) {
            var input = repaired.createInputTopic(TICKS, keys.serializer(), bytes.serializer());
            input.pipeInput(CALL.toString(), original, NOW);
            var spotFixture = fixture("frozen-normalized-tick.json");
            ((ObjectNode) spotFixture.get("metadata")).put("eventId", UUID.randomUUID().toString());
            input.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(spotFixture), NOW);
            String route = plan.route(new RoutingPlan.Shard(SPOT, EXPIRY, 10));
            var store = repaired.<String, byte[]>getKeyValueStore(ShadowTopology.TIMELINES);
            var call = ShardQuoteStore.readHistory(store, route + "/" + CALL, JSON)
                    .select(CALL, START.plusSeconds(3), NOW, Duration.ofSeconds(2));
            var spot = ShardQuoteStore.readHistory(store, route + "/" + SPOT, JSON)
                    .select(SPOT, START.plusSeconds(3), NOW, Duration.ofSeconds(2));
            assertThat(ShardHistory.alignOption(call, spot, Duration.ZERO).reason()).isEqualTo(Reason.ACCEPTED);
            ((ObjectNode) spotFixture.get("metadata")).put("eventId", call.observation().source().eventId().toString());
            input.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(spotFixture), NOW);
            var progress = repaired.createOutputTopic(repairedTopics.progress(), keys.deserializer(), bytes.deserializer());
            var reasons = new java.util.ArrayList<Reason>();
            for (byte[] item : progress.readValuesToList()) {
                reasons.add(JSON.readValue(item, ShadowTopology.Progress.class).disposition());
            }
            assertThat(reasons).contains(Reason.CONFLICTING_EVENT);
            String samePartitionWrongExpiry = plan.route(new RoutingPlan.Shard(SPOT, EXPIRY.plusMonths(1), 10));
            var wrong = new ShadowTopology.Routed(1, "repaired", call.observation(), null, null);
            var shardInput = repaired.createInputTopic(repairedTopics.shards(), keys.serializer(), bytes.serializer());
            assertThatThrownBy(() -> shardInput.pipeInput(samePartitionWrongExpiry, JSON.writeValueAsBytes(wrong), NOW))
                    .hasRootCauseMessage("Observation cannot enter the selected shard");
        }
    }

    private TopologyTestDriver referenceReplayDriver(RoutingPlan plan, ShadowTopology.Topics topics,
                                                     ReferenceSnapshot snapshot, String id) {
        var properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, id);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        properties.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        return new TopologyTestDriver(new ShadowTopology(JSON, snapshot, plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                new SimpleMeterRegistry(), id, 2, Duration.ofMinutes(1)).build(TICKS), properties, NOW);
    }

    @Test
    void topologyJournalsRoutesDeduplicatesAndOrdersCorrections() throws IOException {
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from("qfae-shadow-test", plan.epoch());
        var topology = new ShadowTopology(JSON, references(), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                new SimpleMeterRegistry(), "test-fingerprint", 2, Duration.ofMinutes(1)).build(TICKS, CANDLES, CORRECTED);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-test");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        try (var driver = new TopologyTestDriver(topology, settings, NOW)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var ticks = driver.createInputTopic(TICKS, keys.serializer(), bytes.serializer());
            var candles = driver.createInputTopic(CANDLES, keys.serializer(), bytes.serializer());
            var corrections = driver.createInputTopic(CORRECTED, keys.serializer(), bytes.serializer());
            var journal = driver.createOutputTopic(topics.journal(), keys.deserializer(), bytes.deserializer());
            var progress = driver.createOutputTopic(topics.progress(), keys.deserializer(), bytes.deserializer());
            var disposition = driver.createOutputTopic(topics.rejected(), keys.deserializer(), bytes.deserializer());
            var spot = fixture("frozen-normalized-tick.json");
            byte[] first = JSON.writeValueAsBytes(spot);
            ticks.pipeInput(SPOT.toString(), first, NOW);
            ((ObjectNode) spot.get("metadata")).put("eventId", UUID.randomUUID().toString());
            ticks.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(spot), NOW);
            ticks.pipeInput(SPOT.toString(), first, NOW);
            var changedEnvelope = (ObjectNode) JSON.readTree(first);
            ((ObjectNode) changedEnvelope.get("metadata")).put("timestamp", NOW.toString());
            ticks.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(changedEnvelope), NOW);
            ((ObjectNode) spot.get("metadata")).put("eventId", UUID.randomUUID().toString());
            ((ObjectNode) spot.get("payload")).put("exchangeTimestamp", START.plusSeconds(1).toString());
            ticks.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(spot), NOW);
            ((ObjectNode) spot.get("metadata")).put("eventId", UUID.randomUUID().toString());
            ((ObjectNode) spot.get("payload")).put("exchangeTimestamp", START.plusSeconds(4).toString());
            ticks.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(spot), NOW);
            ticks.pipeInput(SPOT.toString(), new byte[]{1}, NOW);
            var committed = journal.readValuesToList();
            assertThat(committed).hasSize(6);
            assertThat(JSON.readValue(disposition.readValue(), MbdcObservationDecoder.Disposition.class).reason()).isEqualTo(Reason.MALFORMED);
            String shard = plan.route(plan.optionShard(binding(CALL, "kite", 201, Product.OPTION, Side.CE)));
            var timeline = ShardQuoteStore.readHistory(driver.getKeyValueStore(ShadowTopology.TIMELINES),
                    shard + "/" + SPOT, JSON);
            assertThat(timeline.observations()).extracting(o -> o.clocks().marketAt())
                    .containsExactly(START.plusSeconds(2), START.plusSeconds(4));

            var bar = fixture("frozen-candle.json");
            corrections.pipeInput(CALL.toString(), envelope("CANDLE_CORRECTED", bar, bar, 1, UUID.randomUUID()), NOW);
            candles.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", bar, bar, 0, null), NOW);
            corrections.pipeInput(CALL.toString(), envelope("CANDLE_CORRECTED", bar, bar, 3, UUID.randomUUID()), NOW);
            UUID correction = UUID.randomUUID();
            byte[] version2 = envelope("CANDLE_CORRECTED", bar, bar, 2, correction);
            corrections.pipeInput(CALL.toString(), version2, NOW);
            corrections.pipeInput(CALL.toString(), envelope("CANDLE_CORRECTED", bar, bar, 2, correction), NOW);
            corrections.pipeInput(CALL.toString(), envelope("CANDLE_CORRECTED", bar, bar, 3, UUID.randomUUID()), NOW);
            corrections.pipeInput(CALL.toString(), envelope("CANDLE_CORRECTED", bar, bar, 1, UUID.randomUUID()), NOW);
            candles.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", bar, bar, 0, null), NOW);

            var stored = driver.<String, byte[]>getWindowStore(ShadowTopology.CANDLES)
                    .fetch(shard + "/" + CALL + "/kite/201/ONE_MINUTE", START.toEpochMilli());
            assertThat(JSON.readValue(stored, ShadowTopology.StoredBar.class).sequence()).isEqualTo(3);
            var decisions = new java.util.ArrayList<Reason>();
            for (byte[] message : progress.readValuesToList()) {
                decisions.add(JSON.readValue(message, ShadowTopology.Progress.class).disposition());
            }
            assertThat(decisions).contains(Reason.DUPLICATE, Reason.CONFLICTING_EVENT,
                    Reason.CONFLICTING_CORRECTION, Reason.STALE_CORRECTION, Reason.DEFERRED_CORRECTION);

            var mismatched = new ShadowTopology.JournalEntry(1, "different-deployment",
                    JSON.readValue(committed.getFirst(), ShadowTopology.JournalEntry.class).observation());
            var ingressJournal = driver.createInputTopic(topics.journal(), keys.serializer(), bytes.serializer());
            assertThatThrownBy(() -> ingressJournal.pipeInput(SPOT.toString(), JSON.writeValueAsBytes(mismatched), NOW))
                    .hasRootCauseMessage("Wrong shadow journal epoch");
        }
    }

    static RoutingPlan routing(int partitions) {
        return RoutingPlan.from("test", partitions, BigDecimal.TEN, List.of(
                new RoutingPlan.Placement(new RoutingPlan.Shard(SPOT, EXPIRY, 10), 0),
                new RoutingPlan.Placement(new RoutingPlan.Shard(SPOT, EXPIRY.plusMonths(1), 10), partitions - 1)));
    }

    @Test
    void syntheticCanonicalQuotesReachOneVersionedCutAndKeepCoveragePartial() throws IOException {
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from("qfae-shadow-cut", plan.epoch());
        var cutTopics = ShadowTopology.CutTopics.from("qfae-shadow-cut", plan.epoch());
        var coordinator = new ChainCutCoordinator(new com.qfae.pricing.service.AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var expiryInstant = EXPIRY.atTime(15, 30).atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant();
        var topology = new ShadowTopology(JSON, cutReferences(expiryInstant), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                new SimpleMeterRegistry(), "cut-fixture", 8, Duration.ofMinutes(1)).buildCuts(cutTopics, coordinator, TICKS);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-cut-fixture");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        try (var driver = new TopologyTestDriver(topology, settings, NOW)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var ticks = driver.createInputTopic(TICKS, keys.serializer(), bytes.serializer());
            var requests = driver.createInputTopic(cutTopics.requests(), keys.serializer(), bytes.serializer());
            var output = driver.createOutputTopic(cutTopics.observations(), keys.deserializer(), bytes.deserializer());
            ticks.pipeInput(SPOT.toString(), chainTick(SPOT, 101, "100", null), NOW);
            ticks.pipeInput(CALL.toString(), chainTick(CALL, 201, "5", 20L), NOW);
            ticks.pipeInput(PUT.toString(), chainTick(PUT, 202, "5", 10L), NOW);
            var cut = new ChainCut(plan.epoch(), SPOT, "NSE", "TEST", expiryInstant,
                    NOW, NOW, NOW.plusSeconds(10), "test",
                    new ChainCut.Carry(0, 0, "fixture-rates", "fixture-yield", START, NOW.plusSeconds(60), START));
            requests.pipeInput(cut.scope(), JSON.writeValueAsBytes(cut), NOW);
            var published = output.readKeyValue();
            var event = JSON.readValue(published.value, ChainCutAnalytics.Envelope.class);
            assertThat(published.key).isEqualTo(cut.scope());
            assertThat(event.schemaVersion()).isEqualTo(2);
            assertThat(event.knowledgeCut()).isEqualTo(NOW);
            assertThat(event.completeness()).isEqualTo("PARTIAL");
            assertThat(event.eligibleForPointInTime()).isFalse();
            assertThat(event.payload().coverage().observed()).isEqualTo(2);
            assertThat(event.payload().coverage().sourcePrefixVerified()).isFalse();
            assertThat(event.payload().observedOiPcr()).isEqualTo("0.5");
            assertThat(event.payload().legs().getFirst().book().micropriceInrPerUnit()).isEqualTo("5.0000");
            assertThat(event.payload().legs().getFirst().premiums()).anyMatch(p -> p.rawGreeksPerUnit() != null);
            requests.pipeInput(cut.scope(), JSON.writeValueAsBytes(cut), NOW);
            assertThat(output.isEmpty()).isTrue();
            var expiredCarry = new ChainCut.Carry(0, 0, "fixture-rates", "fixture-yield", START, NOW, START);
            var expired = new ChainCut(plan.epoch(), SPOT, "NSE", "TEST", expiryInstant,
                    NOW, NOW, NOW.plusSeconds(10), "test", expiredCarry);
            // A separate output policy is not invented. An unproven same-cut failure cannot replace the first head.
            requests.pipeInput(expired.scope(), JSON.writeValueAsBytes(expired), NOW);
            assertThat(output.isEmpty()).isTrue();
            var expiredPending = new ChainCutCoordinator.Pending(expired, List.of("fixture"), List.of(CALL, PUT),
                    new java.util.TreeMap<>(), false, 1);
            var calculator = new ChainCutAnalytics(new com.qfae.pricing.service.AlignedOptionValuation(
                    new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
            var unavailable = calculator.calculate(expiredPending, NOW, null, "chain").event();
            assertThat(unavailable.reasons()).containsExactly("REFERENCE_EXPIRED");
            assertThat(unavailable.payload()).isNull();
            var lifecycle = driver.createOutputTopic(cutTopics.lifecycle(), keys.deserializer(), bytes.deserializer());
            requests.pipeInput("invalid", new byte[]{1}, NOW);
            var dispositions = new java.util.ArrayList<ShadowTopology.CutLifecycle>();
            for (byte[] bytesValue : lifecycle.readValuesToList()) {
                dispositions.add(JSON.readValue(bytesValue, ShadowTopology.CutLifecycle.class));
            }
            assertThat(dispositions).extracting(ShadowTopology.CutLifecycle::disposition)
                    .contains("DISPATCHED", "ACCEPTED", "PARTIAL", "REJECTED");
        }
    }

    @Test
    void unencodableSecondContractCannotYieldAPartialPublicationSet() {
        var expiry = EXPIRY.atTime(15, 30).atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant();
        var cut = new ChainCut("test", SPOT, "NSE", "TEST", expiry, NOW, NOW, NOW.plusSeconds(10), "test",
                new ChainCut.Carry(0, 0, "fixture-rates", "fixture-yield", START, NOW.plusSeconds(60), START));
        var pending = new ChainCutCoordinator.Pending(cut, List.of("fixture"), List.of(CALL, PUT),
                new java.util.TreeMap<>(), true, 1);
        var analytics = new ChainCutAnalytics(new com.qfae.pricing.service.AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var event = analytics.unavailable(pending, NOW, "chain");
        var encoded = new java.util.ArrayList<Object>();
        assertThatThrownBy(() -> ChainCutCoordinator.prepare(cut.scope(), event, cut, "contract", null, java.util.Map.of(), value -> {
            encoded.add(value);
            return new byte[encoded.size() == 3 ? 32 * 1024 + 1 : 1];
        })).isInstanceOf(IllegalArgumentException.class);
        assertThat(encoded).hasSize(3);
        var prepared = ChainCutCoordinator.prepare(cut.scope(), event, cut, "contract", null, java.util.Map.of(), value -> new byte[1]);
        assertThat(prepared).extracting(ChainCutCoordinator.Publication::sink)
                .containsExactly("chain-shadow-v2", "contract-shadow-v2", "contract-shadow-v2");
        assertThat(encoded.subList(1, 3)).allSatisfy(value -> {
            var contract = (ContractCutObservation) value;
            assertThat(contract.status()).isEqualTo("UNAVAILABLE");
            assertThat(contract.eligibleForPointInTime()).isFalse();
        });
        var former = new UUID(9, 2);
        var formerEvent = new UUID(9, 3);
        var predecessor = new ChainCutCoordinator.RevisionHead(new UUID(9, 1),
                java.util.Map.of(former, formerEvent), false, false, 0, 0);
        var replacement = ChainCutCoordinator.prepare(cut.scope(), event.superseding(predecessor.eventId()),
                cut, "contract", predecessor, java.util.Map.of(), value -> {
                    try { return JSON.writeValueAsBytes(value); }
                    catch (IOException failure) { throw new java.io.UncheckedIOException(failure); }
                });
        assertThat(replacement.stream().filter(row -> row.key().equals(former.toString()))).singleElement().satisfies(row -> {
            var withdrawn = JSON.readValue(row.value(), ContractCutObservation.class);
            assertThat(withdrawn.status()).isEqualTo("WITHDRAWN_FROM_SCOPE");
            assertThat(withdrawn.supersedesContractEventId()).isEqualTo(formerEvent);
            assertThat(withdrawn.eligibleForPointInTime()).isFalse();
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void acceptedCorrectionSupersedesTheAffectedLiveVolatilityWindow(boolean contradictoryPredecessor) throws IOException {
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from("qfae-shadow-volatility", plan.epoch());
        var cutTopics = ShadowTopology.CutTopics.from("qfae-shadow-volatility", plan.epoch());
        var coordinator = new ChainCutCoordinator(new com.qfae.pricing.service.AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var topology = new ShadowTopology(JSON, references(), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                new SimpleMeterRegistry(), "volatility-fixture", 8, Duration.ofMinutes(1)).buildCuts(cutTopics, coordinator,
                List.of(), List.of(new VolatilityCutWork.Policy(CALL, "ONE_MINUTE", 3, 94500)), false, CANDLES, CORRECTED);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-volatility-fixture");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        try (var driver = new TopologyTestDriver(topology, settings, NOW)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var candles = driver.createInputTopic(CANDLES, keys.serializer(), bytes.serializer());
            var corrections = driver.createInputTopic(CORRECTED, keys.serializer(), bytes.serializer());
            var output = driver.createOutputTopic(cutTopics.volatility(), keys.deserializer(), bytes.deserializer());
            ObjectNode middle = null;
            for (int slot = 0; slot < 3; slot++) {
                var bar = fixture("frozen-candle.json");
                bar.put("bucketStartTime", START.plusSeconds(60L * slot).toString());
                bar.put("bucketEndTime", START.plusSeconds(60L * (slot + 1)).toString());
                bar.put("generatedAt", NOW.toString());
                if (slot == 1) middle = bar.deepCopy();
                candles.pipeInput(CALL.toString(), envelope("CANDLE_ONE_MINUTE", bar, bar, 0, null), NOW);
            }
            var original = JSON.readTree(output.readValue());
            assertThat(original.path("coverage").path("matchedBars").asInt()).isEqualTo(3);
            var revised = middle.deepCopy();
            revised.put("close", 102.0);
            revised.put("high", 104.0);
            var wrong = middle.deepCopy().put("high", 990.0);
            var unrelated = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", wrong, revised, 1, UUID.randomUUID()));
            ((ObjectNode) unrelated.path("payload")).put("bucketStartTime", START.plusSeconds(60).toString());
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(unrelated), NOW);
            assertThat(output.isEmpty()).isTrue();
            var command = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", middle, revised, 1, UUID.randomUUID()));
            ((ObjectNode) command.path("payload")).put("bucketStartTime", START.plusSeconds(60).toString());
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(command), NOW);
            var after = JSON.readTree(output.readValue());
            assertThat(after.path("supersedesEventId").asText()).isEqualTo(original.path("eventId").asText());
            assertThat(after.path("coverage").path("matchedBars").asInt()).isEqualTo(3);
            double shiftedReturn = Math.log(102.0 / middle.path("close").asDouble());
            assertThat(after.path("payload").path("intradayRealizedVariance").asDouble())
                    .isCloseTo(2 * shiftedReturn * shiftedReturn, org.assertj.core.data.Offset.offset(1e-14));
            var beforeConflict = contradictoryPredecessor ? revised.deepCopy().put("high", 104.5) : middle;
            var afterConflict = revised.deepCopy().put("high", 105.0);
            if (contradictoryPredecessor) afterConflict.put("tickCount", beforeConflict.path("tickCount").asInt() + 1);
            var conflicting = (ObjectNode) JSON.readTree(envelope("CANDLE_CORRECTED", beforeConflict, afterConflict,
                    contradictoryPredecessor ? 2 : 1, UUID.randomUUID()));
            ((ObjectNode) conflicting.path("payload")).put("bucketStartTime", START.plusSeconds(60).toString());
            if (contradictoryPredecessor) ((ObjectNode) conflicting.path("payload")).put("reason", "LATE_EXCHANGE_TICK_INSERTION");
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(conflicting), NOW);
            var invalidated = JSON.readTree(output.readValue());
            assertThat(invalidated.path("supersedesEventId").asText()).isEqualTo(after.path("eventId").asText());
            assertThat(invalidated.path("payload").path("status").asText()).isEqualTo("CONFLICTING_REVISIONS");
            assertThat(invalidated.path("payload").path("intradayRealizedVariance").isNull()).isTrue();
            corrections.pipeInput(CALL.toString(), JSON.writeValueAsBytes(command), NOW);
            assertThat(output.isEmpty()).isTrue();
        }
    }

    @Test
    void configuredQuoteScopeDispatchesAnAutomaticCutWithoutOperatorRequest() throws IOException {
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from("qfae-shadow-auto", plan.epoch());
        var cutTopics = ShadowTopology.CutTopics.from("qfae-shadow-auto", plan.epoch());
        var expiry = EXPIRY.atTime(15, 30).atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant();
        var time = new java.util.concurrent.atomic.AtomicReference<>(NOW);
        var clock = new Clock() {
            public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(java.time.ZoneId zone) { return this; }
            public Instant instant() { return time.get(); }
        };
        var coordinator = new ChainCutCoordinator(new com.qfae.pricing.service.AlignedOptionValuation(
                new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
        var auto = new ChainCut.Automatic(SPOT, "NSE", "TEST", expiry,
                new ChainCut.Carry(0, 0, "fixture-rates", "fixture-yield", START, NOW.plusSeconds(60), START), null, 2);
        var topology = new ShadowTopology(JSON, cutReferences(expiry), plan, topics, clock,
                new SimpleMeterRegistry(), "auto-fixture", 8, Duration.ofMinutes(1)).buildCuts(cutTopics,
                coordinator, List.of(auto), List.of(), false, TICKS);
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "shadow-auto-fixture");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        settings.put(StreamsConfig.STATE_DIR_CONFIG, state.toString());
        try (var driver = new TopologyTestDriver(topology, settings, NOW)) {
            var keys = Serdes.String();
            var bytes = Serdes.ByteArray();
            var ticks = driver.createInputTopic(TICKS, keys.serializer(), bytes.serializer());
            var output = driver.createOutputTopic(cutTopics.observations(), keys.deserializer(), bytes.deserializer());
            ticks.pipeInput(SPOT.toString(), chainTick(SPOT, 101, "100", null), NOW);
            ticks.pipeInput(CALL.toString(), chainTick(CALL, 201, "5", 20L), NOW);
            ticks.pipeInput(PUT.toString(), chainTick(PUT, 202, "5", 10L), NOW);
            assertThat(output.isEmpty()).isTrue();
            time.set(NOW.plusSeconds(2));
            driver.advanceWallClockTime(Duration.ofSeconds(2));
            var event = JSON.readValue(output.readValue(), ChainCutAnalytics.Envelope.class);
            assertThat(event.cutoffAt()).isEqualTo(NOW.plusSeconds(2));
            assertThat(event.payload().coverage().observed()).isEqualTo(2);
            assertThat(event.eligibleForPointInTime()).isFalse();
            assertThat(output.isEmpty()).isTrue();
        }
    }

    @Test
    void basisChangeUsesComparableContractsAndElapsedCutSeconds() {
        var maturity = NOW.plusSeconds(3600);
        var carry = new ChainCut.Carry(0, 0, "fixture-rate", "fixture-yield", START, maturity, START);
        var cut = new ChainCut(routing(1).epoch(), SPOT, "NSE", "TEST", maturity, NOW, NOW, NOW.plusSeconds(5), "test", carry);
        var previous = NOW.minusSeconds(2).minusMillis(500);
        var spotBefore = new ChainCutAnalytics.Input(SPOT, SPOT, "kite", TICKS, 0, "11", previous, previous);
        var spotNow = new ChainCutAnalytics.Input(SPOT, SPOT, "kite", TICKS, 0, "12", NOW, NOW);
        var futureBefore = new ChainCutAnalytics.Input(CALL, CALL, "kite", TICKS, 0, "13", previous, previous);
        var futureNow = new ChainCutAnalytics.Input(CALL, CALL, "kite", TICKS, 0, "14", NOW, NOW);
        var earlier = new ChainCutAnalytics.PriorBasis(CALL, maturity, "v1", "-1.75", previous, futureBefore);
        var current = new ChainCutAnalytics.PriorBasis(CALL, maturity, "v1", "0.75", NOW, futureNow);
        var prior = new ChainCutAnalytics.Prior(previous, previous, "test", List.of(), spotBefore, List.of(earlier));
        var result = ChainCutAnalytics.basisChange(cut, prior, spotNow, current);
        assertThat(new BigDecimal(result.changeInrPerUnit())).isEqualByComparingTo("2.50");
        assertThat(new BigDecimal(result.velocityInrPerUnitPerSecond())).isEqualByComparingTo("1");
        assertThat(result.baselineFuture()).isEqualTo(futureBefore);
        var rolled = new ChainCutAnalytics.PriorBasis(CALL, maturity.plusSeconds(1), "v1", "0.75", NOW, futureNow);
        assertThat(ChainCutAnalytics.basisChange(cut, prior, spotNow, rolled)).isNull();
    }

    static ReferenceSnapshot cutReferences(Instant expiry) {
        return new ReferenceSnapshot(new ReferenceSnapshot.Manifest("test", List.of(
                entry(binding(SPOT, "kite", 101, Product.SPOT, null), START, null, START),
                new ReferenceSnapshot.Entry(binding(CALL, "kite", 201, Product.OPTION, Side.CE), START, null, START, expiry),
                new ReferenceSnapshot.Entry(binding(PUT, "kite", 202, Product.OPTION, Side.PE), START, null, START, expiry)),
                sessions()));
    }

    static byte[] chainTick(UUID id, long token, String price, Long oi) throws IOException {
        var root = fixture("frozen-normalized-tick.json");
        ((ObjectNode) root.get("metadata")).put("eventId", id.toString()).put("canonicalInstrumentId", id.toString())
                .put("instrumentToken", token).put("timestamp", NOW.toString());
        var quote = (ObjectNode) root.get("payload");
        quote.put("instrumentToken", token).put("lastPrice", new BigDecimal(price))
                .put("exchangeTimestamp", NOW.minusSeconds(1).toString()).put("systemIngressTimestamp", NOW.toString())
                .putNull("lastTradedTimestamp");
        if (oi != null) quote.put("openInterest", oi);
        var book = quote.putObject("marketDepth");
        book.putArray("bids").addObject().put("price", new BigDecimal(price).subtract(new BigDecimal("0.05")))
                .put("quantity", 10).put("orderCount", 1);
        book.putArray("asks").addObject().put("price", new BigDecimal(price).add(new BigDecimal("0.05")))
                .put("quantity", 10).put("orderCount", 1);
        return JSON.writeValueAsBytes(root);
    }

    static ReferenceSnapshot references() {
        return new ReferenceSnapshot(new ReferenceSnapshot.Manifest("test", List.of(
                entry(binding(SPOT, "kite", 101, Product.SPOT, null), START, null, START),
                entry(binding(CALL, "kite", 201, Product.OPTION, Side.CE), START, null, START),
                entry(binding(PUT, "kite", 202, Product.OPTION, Side.PE), START, null, START)), sessions()));
    }

    private static ReferenceSnapshot.Entry entry(Binding b, Instant from, Instant to, Instant known) {
        return new ReferenceSnapshot.Entry(b, from, to, known, b.expiry() == null ? null : NOW.plus(Duration.ofDays(30)));
    }

    private static List<ReferenceSnapshot.Session> sessions() {
        return List.of(new ReferenceSnapshot.Session("NSE", "TEST", START, NOW.plusSeconds(1), START.minusSeconds(10)));
    }

    private static Binding binding(UUID id, String provider, long token, Product product, Side side) {
        return new Binding(id, product == Product.SPOT ? id : SPOT, provider, token, "NSE", "TEST",
                "SYNTHETIC", product, product == Product.SPOT ? null : EXPIRY, side == null ? null : BigDecimal.valueOf(100),
                side, new BigDecimal("0.05"), 1, "test-v1");
    }

    static ObjectNode fixture(String file) throws IOException {
        try (var stream = ShadowFoundationTest.class.getResourceAsStream("/mbdc/" + file)) {
            return (ObjectNode) JSON.readTree(stream);
        }
    }

    static void startIsolatedBroker(EmbeddedKafkaBroker broker) {
        String shared = EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS;
        String isolated = "qfae.shadow.test-brokers";
        String previousShared = System.getProperty(shared);
        String previousIsolated = System.getProperty(isolated);
        try {
            broker.brokerListProperty(isolated).afterPropertiesSet();
        } finally {
            restoreProperty(shared, previousShared);
            restoreProperty(isolated, previousIsolated);
        }
    }

    private static void restoreProperty(String property, String previous) {
        if (previous == null) {
            System.clearProperty(property);
        } else {
            System.setProperty(property, previous);
        }
    }

    static byte[] envelope(String type, ObjectNode original, ObjectNode corrected, int sequence, UUID correction) throws IOException {
        var root = fixture("frozen-normalized-tick.json");
        ((ObjectNode) root.get("metadata")).put("eventId", UUID.randomUUID().toString()).put("eventType", type)
                .put("instrumentToken", 201).put("canonicalInstrumentId", CALL.toString()).put("timestamp", NOW.toString());
        if (correction == null) {
            root.set("payload", original);
        } else {
            var payload = root.putObject("payload");
            payload.put("instrumentToken", 201).put("correctionId", correction.toString()).put("correctionSequence", sequence)
                    .put("appliedAt", NOW.toString()).put("reason", "test").put("bucketStartTime", START.toString())
                    .put("timeFrame", "ONE_MINUTE");
            payload.set("originalCandle", original);
            payload.set("correctedCandle", corrected);
        }
        return JSON.writeValueAsBytes(root);
    }

    private static MbdcObservationDecoder.Result decode(MbdcObservationDecoder decoder, ObjectNode root, String key) throws IOException {
        return decoder.decode(new MbdcObservationDecoder.Input(TICKS, 1, 2, key, NOW.toEpochMilli()),
                JSON.writeValueAsBytes(root), NOW);
    }
}
