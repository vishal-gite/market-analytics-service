package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.cumulative.CumulativeCounter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

@EnabledIfSystemProperty(named = "qfae.shadow.kafka-test", matches = "true")
class ShadowKafkaRuntimeTest {
    @TempDir Path state;

    @Test
    void committedCutRunsThroughRealShardAndWorkerTopics() throws Exception {
        String namespace = "qfae-shadow-cut-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(1);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var cutTopics = ShadowTopology.CutTopics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1", "transaction.state.log.min.isr", "1",
                        "offsets.topic.replication.factor", "1", "group.initial.rebalance.delay.ms", "0",
                        "auto.create.topics.enable", "false"));
        var abortOnce = new java.util.concurrent.atomic.AtomicBoolean();
        var oversized = new java.util.concurrent.atomic.AtomicBoolean();
        var testCodec = JSON.copy().registerModule(new com.fasterxml.jackson.databind.module.SimpleModule()
                .addSerializer(ChainCutAnalytics.Envelope.class, new com.fasterxml.jackson.databind.JsonSerializer<>() {
                    @Override
                    public void serialize(ChainCutAnalytics.Envelope value, com.fasterxml.jackson.core.JsonGenerator output,
                                          com.fasterxml.jackson.databind.SerializerProvider serializers) throws java.io.IOException {
                        if (value.revisionAuthority() != null && value.payload() != null && oversized.get()) {
                            output.writeString("x".repeat(512 * 1024));
                        } else {
                            output.writeTree(JSON.valueToTree(value));
                        }
                    }
                }));
        var metrics = new SimpleMeterRegistry() {
            @Override protected Counter newCounter(Meter.Id id) {
                if (id.getName().equals("qfae.shadow.cut.work.lifecycle") && "COMPLETE".equals(id.getTag("disposition"))) {
                    return new CumulativeCounter(id) {
                        @Override public void increment(double amount) {
                            if (abortOnce.compareAndSet(false, true)) throw new IllegalStateException("Abort complete shadow revision");
                            super.increment(amount);
                        }
                    };
                }
                return super.newCounter(id);
            }
        };
        try {
            startIsolatedBroker(broker);
            var names = new java.util.ArrayList<>(topics.all());
            names.addAll(cutTopics.all());
            broker.addTopics(names.stream().map(name -> new NewTopic(name, 1, (short) 1)
                    .configs(Map.of("retention.ms", "3600000", "retention.bytes", "67108864")))
                    .toArray(NewTopic[]::new));
            String servers = broker.getBrokersAsString();
            var expiry = EXPIRY.atTime(15, 30).atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant();
            var coordinator = new ChainCutCoordinator(new com.qfae.pricing.service.AlignedOptionValuation(
                    new com.qfae.pricing.iv.BrentImpliedVolatilitySolver(100, 1e-7, .0001, 5)));
            var runtimeAt = new java.util.concurrent.atomic.AtomicReference<>(NOW);
            var runtimeClock = new Clock() {
                @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
                @Override public Clock withZone(java.time.ZoneId zone) { return Clock.fixed(instant(), zone); }
                @Override public java.time.Instant instant() { return runtimeAt.get(); }
            };
            var topology = new ShadowTopology(testCodec, cutReferences(expiry), plan, topics, runtimeClock,
                    metrics, "private-cut-runtime-fixture", 8, Duration.ofMinutes(1)).buildCuts(cutTopics, coordinator, TICKS);
            var settings = new ShadowConfiguration.Settings(servers, namespace, state.resolve("fixture.json"),
                    state.resolve("cut-runtime"), true, 1, 8, Duration.ofMinutes(1), 4_294_967_296L, List.of(TICKS));
            var peerSettings = ShadowRuntime.configuration(settings, plan.epoch());
            peerSettings.put(org.apache.kafka.streams.StreamsConfig.STATE_DIR_CONFIG, state.resolve("correction-peer").toString());
            peerSettings.put(org.apache.kafka.streams.StreamsConfig.CLIENT_ID_CONFIG, "f2-correction-peer");
            peerSettings.put("consumer.auto.offset.reset", "none");
            var peerTopology = new ShadowTopology(testCodec, cutReferences(expiry), plan, topics, runtimeClock,
                    metrics, "private-cut-runtime-fixture", 8, Duration.ofMinutes(1)).buildCuts(cutTopics, coordinator, TICKS);
            try (var admin = Admin.create(Map.of("bootstrap.servers", servers));
                 var peer = new KafkaStreams(peerTopology, peerSettings);
                 var writer = new KafkaProducer<>(Map.of("bootstrap.servers", servers),
                         Serdes.String().serializer(), Serdes.ByteArray().serializer());
                 var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", servers, "isolation.level", "read_committed"),
                         Serdes.String().deserializer(), Serdes.ByteArray().deserializer())) {
                names.add(TICKS);
                var ids = admin.describeTopics(names).allTopicNames().get(10, TimeUnit.SECONDS).entrySet().stream()
                        .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().topicId().toString()));
                var runtime = new ShadowRuntime(settings, plan, topics, topology, metrics, cutTopics.all(), ids);
                try {
                    runtime.start();
                    await().atMost(Duration.ofSeconds(35)).until(() -> runtime.health().getStatus()
                            .equals(org.springframework.boot.actuate.health.Status.UP));
                    writer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), SPOT.toString(), chainTick(SPOT, 101, "100", null))).get();
                    writer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), CALL.toString(), chainTick(CALL, 201, "5", 20L))).get();
                    writer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), PUT.toString(), chainTick(PUT, 202, "5", 10L))).get();
                    var progress = new TopicPartition(topics.progress(), 0);
                    reader.assign(List.of(progress));
                    reader.seekToBeginning(List.of(progress));
                    var processed = new java.util.HashSet<UUID>();
                    await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                        for (var record : reader.poll(Duration.ofMillis(150))) {
                            var step = JSON.readValue(record.value(), ShadowTopology.Progress.class);
                            if (step.stage().equals("shard") && step.route().contains(EXPIRY.toString())) {
                                processed.add(step.observationId());
                            }
                        }
                        assertThat(processed).hasSize(3);
                    });
                    var cut = new ChainCut(plan.epoch(), SPOT, "NSE", "TEST", expiry, NOW, NOW, NOW.plusSeconds(20),
                            "test", new ChainCut.Carry(0, 0, "mbdc:" + CutIdentity.hash("fixture-rates"), "fixture-yield", START,
                            NOW.plusSeconds(60), START));
                    var destination = new TopicPartition(cutTopics.observations(), 0);
                    reader.assign(List.of(destination));
                    reader.seekToBeginning(List.of(destination));
                    var first = new ChainCut(plan.epoch(), SPOT, "NSE", "TEST", expiry, NOW, NOW, NOW.plusSeconds(19),
                            "test", cut.carry());
                    writer.send(new ProducerRecord<>(cutTopics.requests(), 0, NOW.toEpochMilli(),
                            cut.scope(), JSON.writeValueAsBytes(first))).get();
                    var initial = new java.util.ArrayList<ChainCutAnalytics.Envelope>();
                    await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                        for (var record : reader.poll(Duration.ofMillis(150))) {
                            initial.add(JSON.readValue(record.value(), ChainCutAnalytics.Envelope.class));
                        }
                        assertThat(initial).hasSize(1);
                    });
                    assertThat(initial.getFirst().eligibleForPointInTime()).isFalse();
                    var proofClock = Clock.offset(Clock.systemUTC(), Duration.between(java.time.Instant.now(), NOW.plusMillis(100)));
                    try (var probe = new KafkaConsumer<>(Map.of("bootstrap.servers", servers,
                            "isolation.level", "read_committed", "auto.offset.reset", "none"),
                            Serdes.ByteArray().deserializer(), Serdes.ByteArray().deserializer())) {
                        var proof = new BrokerCutAttestor(namespace + "-v1-" + plan.epoch(), ids, proofClock)
                                .attest(admin, probe, cut, List.of(TICKS), topics);
                        assertThat(proof.fences()).hasSize(5);
                        byte[] request = JSON.writeValueAsBytes(cut.withPrefix(proof));
                        for (int i = 0; i < 2; i++) writer.send(new ProducerRecord<>(cutTopics.certified(), 0,
                                NOW.toEpochMilli(), cut.scope(), request)).get();
                    }
                    var lifecycle = new TopicPartition(cutTopics.lifecycle(), 0);
                    var contracts = new TopicPartition(cutTopics.contracts(), 0);
                    await().atMost(Duration.ofSeconds(35)).until(() -> abortOnce.get()
                            && "ERROR".equals(runtime.health().getDetails().get("streams")));
                    reader.assign(List.of(destination, contracts));
                    reader.seekToBeginning(List.of(destination, contracts));
                    var committedBeforeRecovery = new java.util.ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]>>();
                    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                        reader.poll(Duration.ofMillis(200)).forEach(committedBeforeRecovery::add);
                        assertThat(committedBeforeRecovery).hasSize(3);
                    });
                    for (var record : committedBeforeRecovery) {
                        assertThat(JSON.readTree(record.value()).path("eligibleForPointInTime").asBoolean()).isFalse();
                    }
                    runtime.stop();
                    var applicationGroup = namespace + "-v1-" + plan.epoch();
                    var usedInput = new TopicPartition(TICKS, 0);
                    var unusedInput = new TopicPartition(TICKS, 1);
                    var beforeRestart = admin.listConsumerGroupOffsets(applicationGroup)
                            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                    assertThat(beforeRestart).containsKey(usedInput).doesNotContainKey(unusedInput);
                    runtime.start();
                    await().atMost(Duration.ofSeconds(35)).until(() -> runtime.health().getStatus()
                            .equals(org.springframework.boot.actuate.health.Status.UP));
                    var afterRestart = admin.listConsumerGroupOffsets(applicationGroup)
                            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                    assertThat(afterRestart.get(unusedInput).offset()).isZero();
                    assertThat(afterRestart.get(usedInput).offset()).isEqualTo(beforeRestart.get(usedInput).offset());
                    reader.assign(List.of(destination, lifecycle, contracts));
                    reader.seekToBeginning(List.of(destination, lifecycle, contracts));
                    var received = new java.util.ArrayList<ChainCutAnalytics.Envelope>();
                    var legs = new java.util.HashMap<UUID, ContractCutObservation>();
                    var dispositions = new java.util.ArrayList<ShadowTopology.CutLifecycle>();
                    await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                        for (var record : reader.poll(Duration.ofMillis(150))) {
                            if (record.topic().equals(cutTopics.lifecycle())) {
                                dispositions.add(JSON.readValue(record.value(), ShadowTopology.CutLifecycle.class));
                            } else if (record.topic().equals(cutTopics.contracts())) {
                                var leg = JSON.readValue(record.value(), ContractCutObservation.class);
                                assertThat(record.key()).isEqualTo(leg.contractId().toString());
                                assertThat(legs.put(leg.eventId(), leg)).isNull();
                            } else received.add(JSON.readValue(record.value(), ChainCutAnalytics.Envelope.class));
                        }
                        assertThat(received).as("cut lifecycle %s", dispositions).hasSize(2);
                        assertThat(legs).hasSize(4);
                    });
                    var chain = received.getLast();
                    assertThat(chain.supersedesEventId()).isEqualTo(initial.getFirst().eventId());
                    assertThat(chain.payload().observedOiPcr()).isEqualTo("0.5");
                    assertThat(chain.payload().coverage().eligible()).isEqualTo(2);
                    assertThat(chain.eligibleForPointInTime()).isTrue();
                    assertThat(chain.payload().causalPrefix().fences()).hasSize(5);
                    legs.values().stream().filter(ContractCutObservation::eligibleForPointInTime).forEach(leg -> {
                        assertThat(leg.chainEventId()).isEqualTo(chain.eventId());
                        assertThat(leg.supersedesChainEventId()).isEqualTo(initial.getFirst().eventId());
                        var priorLeg = legs.get(leg.supersedesContractEventId());
                        assertThat(priorLeg).isNotNull();
                        assertThat(priorLeg.contractId()).isEqualTo(leg.contractId());
                        assertThat(priorLeg.chainEventId()).isEqualTo(initial.getFirst().eventId());
                        assertThat(leg.contract()).isIn(chain.payload().legs());
                        assertThat(leg.carry()).isEqualTo(cut.carry());
                        assertThat(leg.ivHistory().status()).isEqualTo("INSUFFICIENT_HISTORY");
                    });
                    assertThat(legs.values().stream().filter(ContractCutObservation::eligibleForPointInTime)).hasSize(2);
                    if (Boolean.getBoolean("qfae.chain.projection-test")) {
                        verifyCommittedContractProjection(servers, cutTopics, cut, chain, legs);
                    }
                    var laterMarket = NOW.plusMillis(200);
                    runtimeAt.set(laterMarket);
                    var newerRate = new ChainCut.Carry(.02, 0, "mbdc:" + CutIdentity.hash("newer-observation"), "fixture-yield",
                            START, NOW.plusSeconds(60), START, cut.carry().rateRef());
                    var laterCut = new ChainCut(cut.epoch(), SPOT, "NSE", "TEST", expiry, laterMarket, laterMarket,
                            laterMarket.plusSeconds(20), "test", newerRate, List.of(), null,
                            new CausalPrefix(laterMarket, chain.payload().causalPrefix().fences()));
                    writer.send(new ProducerRecord<>(cutTopics.certified(), 0, laterMarket.toEpochMilli(), cut.scope(),
                            JSON.writeValueAsBytes(laterCut))).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(3);
                        assertThat(legs).hasSize(6);
                    });
                    var dependent = received.getLast();
                    assertThat(dependent.payload().attributions()).hasSize(2)
                            .allMatch(attribution -> chain.eventId().equals(attribution.baselineChainEventId()));

                    var cutWork = new TopicPartition(cutTopics.work(), 0);
                    peer.start();
                    await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                        assertThat(peer.state()).isEqualTo(KafkaStreams.State.RUNNING);
                        assertThat(admin.describeConsumerGroups(List.of(applicationGroup)).all().get(5, TimeUnit.SECONDS)
                                .get(applicationGroup).members()).hasSize(2);
                    });
                    runtime.stop();
                    await().atMost(Duration.ofSeconds(55)).untilAsserted(() -> {
                        assertThat(peer.state()).isEqualTo(KafkaStreams.State.RUNNING);
                        var members = admin.describeConsumerGroups(List.of(applicationGroup)).all().get(5, TimeUnit.SECONDS)
                                .get(applicationGroup).members();
                        assertThat(members).hasSize(1).filteredOn(member -> member.assignment().topicPartitions().contains(cutWork))
                                .singleElement().satisfies(member -> assertThat(member.clientId()).startsWith("f2-correction-peer"));
                    });

                    var revised = "mbdc:" + CutIdentity.hash("corrected-reference");
                    var learned = NOW.plusSeconds(1);
                    var carry = new ChainCut.Carry(.04, 0, revised, "fixture-yield", START, NOW.plusSeconds(60), learned,
                            cut.carry().rateRef());
                    var correction = new ChainCutCoordinator.ReferenceRevision(cut.epoch(), cut.carry().rateRef(),
                            cut.carry().rateRef(), learned, carry, List.of(), List.of(CALL, PUT));
                    runtimeAt.set(learned.plusSeconds(1));
                    var authorized = referenceWork(cutTopics, cut, correction);
                    writer.send(authorized).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(5);
                        assertThat(legs).hasSize(10);
                    });
                    var replacement = received.get(3);
                    var repairedAttribution = received.getLast();
                    assertThat(replacement.supersedesEventId()).isEqualTo(chain.eventId());
                    assertThat(replacement.payload().coverage().eligible()).isEqualTo(chain.payload().coverage().eligible());
                    assertThat(replacement.cutoffAt()).isEqualTo(chain.cutoffAt());
                    assertThat(replacement.knowledgeCut()).isEqualTo(learned);
                    assertThat(replacement.payload().causalPrefix().knowledgeCut()).isEqualTo(chain.knowledgeCut());
                    assertThat(replacement.payload().legs()).extracting(ChainCutAnalytics.Leg::input)
                            .containsExactlyElementsOf(chain.payload().legs().stream().map(ChainCutAnalytics.Leg::input).toList());
                    assertThat(replacement.payload().legs().getFirst().premiums())
                            .isNotEqualTo(chain.payload().legs().getFirst().premiums());
                    assertThat(repairedAttribution.supersedesEventId()).isEqualTo(dependent.eventId());
                    assertThat(repairedAttribution.carryEvidence()).isEqualTo(newerRate);
                    assertThat(repairedAttribution.payload().attributions()).hasSize(2).allSatisfy(attribution -> {
                        assertThat(attribution.baselineChainEventId()).isEqualTo(replacement.eventId());
                        assertThat(attribution.baselineCarry()).isEqualTo(carry);
                        var start = attribution.baselineValuation();
                        var end = attribution.currentValuation();
                        var expectedChange = com.qfae.pricing.service.PremiumAttribution.change(
                                start.input(), start.volatility(), end.input(), end.volatility());
                        assertThat(attribution.change()).usingRecursiveComparison()
                                .withComparatorForType((left, right) -> Math.abs(left - right) <= 2e-12
                                        ? 0 : Double.compare(left, right), Double.class).isEqualTo(expectedChange);
                    });
                    var lastLearned = learned.plusMillis(10);
                    var tooLarge = "mbdc:" + CutIdentity.hash("oversized-reference");
                    var oversizedCarry = new ChainCut.Carry(.05, 0, tooLarge, "fixture-yield", START,
                            NOW.plusSeconds(60), lastLearned, tooLarge);
                    var revoke = new ChainCutCoordinator.ReferenceRevision(cut.epoch(), revised, revised, lastLearned, oversizedCarry);
                    oversized.set(true);
                    writer.send(referenceWork(cutTopics, cut, revoke)).get();
                    writer.send(authorized).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(7);
                        assertThat(legs).hasSize(14);
                    });
                    var invalidated = received.getLast();
                    assertThat(invalidated.supersedesEventId()).isEqualTo(repairedAttribution.eventId());
                    assertThat(invalidated.eligibleForPointInTime()).isFalse();
                    assertThat(invalidated.payload()).isNull();
                    assertThat(invalidated.reasons()).contains("REPLACEMENT_OUTPUT_UNAVAILABLE");
                    assertThat(legs.values()).filteredOn(leg -> leg.chainEventId().equals(invalidated.eventId()))
                            .extracting(ContractCutObservation::status).containsExactly("INVALIDATED", "INVALIDATED");

                    oversized.set(false);
                    var certifiedAt = learned.plusMillis(50);
                    var evidence = CutIdentity.hash("fixture-certified-conflict");
                    var freshProof = new CausalPrefix(certifiedAt, chain.payload().causalPrefix().fences());
                    var acceptedClaim = new ChainCut.RevisionAuthority(invalidated.eventId(), evidence, certifiedAt,
                            ChainCut.RevisionAction.REPLACE);
                    var acceptedCut = new ChainCut(cut.epoch(), SPOT, "NSE", "TEST", expiry, laterMarket, certifiedAt,
                            certifiedAt.plusSeconds(10), "test", oversizedCarry, List.of(), null, freshProof, acceptedClaim);
                    writer.send(new ProducerRecord<>(cutTopics.certified(), 0, certifiedAt.toEpochMilli(), cut.scope(),
                            JSON.writeValueAsBytes(acceptedCut))).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(8);
                        assertThat(legs).hasSize(16);
                    });
                    var restored = received.getLast();
                    assertThat(restored.eligibleForPointInTime()).isTrue();
                    var disputedClaim = new ChainCut.RevisionAuthority(invalidated.eventId(), evidence, certifiedAt,
                            ChainCut.RevisionAction.WITHDRAW);
                    var disputedCut = new ChainCut(cut.epoch(), SPOT, "NSE", "TEST", expiry, laterMarket, certifiedAt,
                            certifiedAt.plusSeconds(10), "test", oversizedCarry, List.of(), null, freshProof, disputedClaim);
                    writer.send(new ProducerRecord<>(cutTopics.certified(), 0, certifiedAt.toEpochMilli(), cut.scope(),
                            JSON.writeValueAsBytes(disputedCut))).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(9);
                        assertThat(legs).hasSize(18);
                    });
                    assertThat(received.getLast().supersedesEventId()).isEqualTo(restored.eventId());
                    assertThat(received.getLast().reasons()).contains("CONFLICTING_AUTHORITY_OR_CAPTURE");
                    assertThat(received.getLast().eligibleForPointInTime()).isFalse();

                    var pinned = new ChainCut.Carry(.03, 0, "fixture-pinned", "fixture-yield", START,
                            NOW.plusSeconds(60), START);
                    for (long offset : List.of(400L, 600L)) {
                        var market = NOW.plusMillis(offset);
                        var nextCut = new ChainCut(cut.epoch(), SPOT, "NSE", "TEST", expiry, market, market,
                                market.plusSeconds(10), "test", pinned, List.of(), null,
                                new CausalPrefix(market, chain.payload().causalPrefix().fences()));
                        writer.send(new ProducerRecord<>(cutTopics.certified(), 0, market.toEpochMilli(), cut.scope(),
                                JSON.writeValueAsBytes(nextCut))).get();
                    }
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(11);
                    });
                    var earlier = received.get(9);
                    var later = received.getLast();
                    assertThat(later.payload().attributions()).hasSize(2).allMatch(a -> earlier.eventId().equals(a.baselineChainEventId()));
                    var revokeAt = certifiedAt.plusMillis(10);
                    var pinnedWithdrawal = new ChainCut.RevisionAuthority(earlier.eventId(), CutIdentity.hash("pinned-baseline-invalid"),
                            revokeAt, ChainCut.RevisionAction.WITHDRAW);
                    var withdrawBaseline = new ChainCut(cut.epoch(), SPOT, "NSE", "TEST", expiry, earlier.cutoffAt(), revokeAt,
                            revokeAt.plusSeconds(10), "test", pinned, List.of(), null,
                            new CausalPrefix(revokeAt, chain.payload().causalPrefix().fences()), pinnedWithdrawal);
                    writer.send(new ProducerRecord<>(cutTopics.certified(), 0, revokeAt.toEpochMilli(), cut.scope(),
                            JSON.writeValueAsBytes(withdrawBaseline))).get();
                    await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                        readRevisions(reader, cutTopics, received, legs);
                        assertThat(received).hasSize(13);
                        assertThat(legs).hasSize(26);
                    });
                    var recomputed = received.getLast();
                    assertThat(recomputed.supersedesEventId()).isEqualTo(later.eventId());
                    assertThat(recomputed.payload().attributions()).isEmpty();
                    assertThat(recomputed.payload().legs()).isEqualTo(later.payload().legs());
                } finally {
                    runtime.stop();
                }
            }
        } finally {
            metrics.close();
            broker.destroy();
        }
    }

    private static ProducerRecord<String, byte[]> referenceWork(ShadowTopology.CutTopics topics, ChainCut cut,
            ChainCutCoordinator.ReferenceRevision correction) throws java.io.IOException {
        var record = new ProducerRecord<String, byte[]>(topics.work(), 0, correction.knownAt().toEpochMilli(),
                cut.scope(), JSON.writeValueAsBytes(correction));
        record.headers().add(ChainCutCoordinator.REFERENCE_REVISION_HEADER, new byte[]{1});
        return record;
    }

    private static void readRevisions(KafkaConsumer<String, byte[]> reader, ShadowTopology.CutTopics topics,
            List<ChainCutAnalytics.Envelope> chains, Map<UUID, ContractCutObservation> legs) throws java.io.IOException {
        for (var record : reader.poll(Duration.ofMillis(150))) {
            if (record.topic().equals(topics.observations())) {
                chains.add(JSON.readValue(record.value(), ChainCutAnalytics.Envelope.class));
            } else if (record.topic().equals(topics.contracts())) {
                var leg = JSON.readValue(record.value(), ContractCutObservation.class);
                assertThat(legs.put(leg.eventId(), leg)).isNull();
            }
        }
    }

    private static void verifyCommittedContractProjection(String brokers, ShadowTopology.CutTopics topics, ChainCut cut,
            ChainCutAnalytics.Envelope chain, Map<UUID, ContractCutObservation> legs) throws Exception {
        String url = System.getProperty("qfae.chain.jdbc-url", "");
        assertThat(url).matches("jdbc:postgresql://127\\.0\\.0\\.1:[0-9]+/qfae_chain_test");
        var root = new org.springframework.jdbc.core.JdbcTemplate(
                new org.springframework.jdbc.datasource.DriverManagerDataSource(url, "postgres", ""));
        String schema = "qfae_kafka_" + UUID.randomUUID().toString().replace("-", "");
        root.execute("CREATE SCHEMA " + schema);
        var source = new org.springframework.jdbc.datasource.DriverManagerDataSource(url + "?currentSchema=" + schema, "postgres", "");
        var jdbc = new org.springframework.jdbc.core.JdbcTemplate(source);
        for (String name : List.of("V7__shadow_chain_observations.sql", "V8__shadow_chain_supersession.sql",
                "V9__shadow_chain_revision_views.sql",
                "V10__shadow_chain_as_of_reads.sql", "V12__immutable_shadow_contract_observations.sql",
                "V13__shadow_current_contract_expiry.sql", "V14__shadow_reference_authority.sql", "V16__shadow_scope_authority.sql",
                "V17__shadow_reference_correction_work.sql", "V18__historical_rate_revision_lookup.sql")) {
            jdbc.execute(java.nio.file.Files.readString(Path.of("src/main/resources/db/migration", name)));
        }
        var transactions = new org.springframework.jdbc.datasource.DataSourceTransactionManager(source);
        var factory = new ShadowChainProjection();
        var registry = new SimpleMeterRegistry();
        try {
            var chainListener = factory.shadowChainProjectionListener(topics.observations(), brokers, jdbc, transactions, JSON, registry);
            var contractListener = factory.shadowContractProjectionListener(topics.observations(), brokers, jdbc, transactions, JSON, registry);
            try {
                chainListener.start();
                contractListener.start();
                await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                    assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_chain_observation", Integer.class)).isEqualTo(2);
                    assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_contract_observation", Integer.class)).isEqualTo(4);
                    assertThat(jdbc.queryForList("SELECT event_id FROM shadow_contract_observation", UUID.class))
                            .containsExactlyInAnyOrderElementsOf(legs.keySet());
                });
                long next = jdbc.queryForObject("SELECT projected_next_offset FROM shadow_contract_projection_progress", Long.class);
                var visible = jdbc.queryForObject("SELECT event_id FROM shadow_contract_at_observed_prefix(?, ?, ?, ?, ?, ?)",
                        UUID.class, topics.observations() + "|" + cut.scope(), topics.contracts(), 0, next, CALL,
                        chain.calculationConfigHash());
                assertThat(legs.get(visible).eligibleForPointInTime()).isTrue();
                var beforeExpiry = cut.expiry().minusNanos(1);
                String status = "SELECT current_status FROM shadow_current_contract(?, ?, ?, ?, ?, ?, ?)";
                String scope = topics.observations() + "|" + cut.scope();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_chain_latest_eligible", Integer.class)).isZero();
                jdbc.update("""
                        INSERT INTO shadow_scope_authority(namespace, logical_scope, projected_scope, reference_mode)
                        VALUES ('fixture', ?, ?, 'MANAGED')
                        """, cut.scope(), scope);
                assertThat(jdbc.queryForObject(status, String.class, scope, chain.calculationConfigHash(), CALL,
                        beforeExpiry.getEpochSecond(), beforeExpiry.getNano(), beforeExpiry.getEpochSecond(),
                        beforeExpiry.getNano())).isEqualTo("REFERENCE_OR_SCOPE_UNAVAILABLE");
                jdbc.update("""
                        INSERT INTO shadow_reference_evidence(scope, evidence_id, content_id, acquired_at, evidence)
                        VALUES (?, ?, 'fixture', now(), '{}'::jsonb)
                        """, scope, cut.carry().rateRef().substring(5));
                jdbc.update("""
                        INSERT INTO shadow_reference_head(scope, evidence_id, status, valid_until)
                        VALUES (?, ?, 'AVAILABLE', now() + interval '1 minute')
                        """, scope, cut.carry().rateRef().substring(5));
                assertThat(jdbc.queryForObject(status, String.class, topics.observations() + "|" + cut.scope(),
                        chain.calculationConfigHash(), CALL, beforeExpiry.getEpochSecond(), beforeExpiry.getNano(),
                        beforeExpiry.getEpochSecond(), beforeExpiry.getNano())).isEqualTo("ELIGIBLE");
                assertThat(jdbc.queryForObject(status, String.class, topics.observations() + "|" + cut.scope(),
                        chain.calculationConfigHash(), CALL, cut.expiry().getEpochSecond(), cut.expiry().getNano(),
                        cut.expiry().getEpochSecond(), cut.expiry().getNano())).isEqualTo("EXPIRED");
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_chain_latest_eligible", Integer.class)).isEqualTo(1);
                var priorSampleChain = UUID.randomUUID();
                var confirmedAt = chain.knowledgeCut().plusNanos(2);
                jdbc.update("""
                        INSERT INTO shadow_chain_observation(event_id, scope, market_second, market_nano,
                            knowledge_second, knowledge_nano, payload) VALUES (?, ?, ?, 0, ?, 0, '{}'::jsonb)
                        """, priorSampleChain, scope, chain.cutoffAt().getEpochSecond() - 1, chain.knowledgeCut().getEpochSecond() - 1);
                jdbc.update("""
                        INSERT INTO shadow_chain_observation(event_id, scope, market_second, market_nano,
                            knowledge_second, knowledge_nano, payload, supersedes_event_id)
                        VALUES (?, ?, ?, 0, ?, ?, '{"revisionAuthority":{"action":"WITHDRAW"}}'::jsonb, ?)
                        """, UUID.randomUUID(), scope, chain.cutoffAt().getEpochSecond() - 1, confirmedAt.getEpochSecond(),
                        confirmedAt.getNano(), priorSampleChain);
                jdbc.update("""
                        UPDATE shadow_contract_observation SET payload = jsonb_set(payload,
                            '{ivHistory,inputChainEvents}', jsonb_build_array(?::text)) WHERE event_id = ?
                        """, priorSampleChain.toString(), visible);
                String immutable = "SELECT event_id FROM shadow_immutable_contract_as_of(?, ?, ?, ?, ?, ?, ?)";
                assertThat(jdbc.queryForObject(immutable, UUID.class, scope, chain.calculationConfigHash(), CALL,
                        chain.cutoffAt().getEpochSecond(), chain.cutoffAt().getNano(), confirmedAt.getEpochSecond(),
                        confirmedAt.getNano() - 1)).isEqualTo(visible);
                assertThat(jdbc.queryForList(immutable, UUID.class, scope, chain.calculationConfigHash(), CALL,
                        chain.cutoffAt().getEpochSecond(), chain.cutoffAt().getNano(), confirmedAt.getEpochSecond(),
                        confirmedAt.getNano())).isEmpty();
                var correctionAt = chain.knowledgeCut().plusNanos(3);
                jdbc.update("""
                        INSERT INTO shadow_reference_withdrawal(scope, evidence_id, reason, known_at, retry_at,
                            correction, correction_known_second, correction_known_nano)
                        VALUES (?, ?, 'REFERENCE_SUPERSEDED', now(), now(), '{}'::jsonb, ?, ?)
                        """, scope, cut.carry().rateRef().substring(5), correctionAt.getEpochSecond(), correctionAt.getNano());
                String asOf = "SELECT event_id FROM shadow_chain_as_of(?, ?, ?, ?, ?, ?)";
                assertThat(jdbc.queryForObject(asOf, UUID.class, scope, chain.calculationConfigHash(),
                        chain.cutoffAt().getEpochSecond(), chain.cutoffAt().getNano(), correctionAt.getEpochSecond(),
                        correctionAt.getNano() - 1)).isEqualTo(chain.eventId());
                assertThat(jdbc.queryForList(asOf, UUID.class, scope, chain.calculationConfigHash(),
                        chain.cutoffAt().getEpochSecond(), chain.cutoffAt().getNano(), correctionAt.getEpochSecond(),
                        correctionAt.getNano())).isEmpty();
                jdbc.update("UPDATE shadow_scope_authority SET projected_scope = ? WHERE projected_scope = ?", "new-epoch|" + cut.scope(), scope);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_chain_latest_eligible", Integer.class)).isZero();
                jdbc.update("UPDATE shadow_scope_authority SET projected_scope = ? WHERE logical_scope = ?", scope, cut.scope());
                jdbc.update("""
                        UPDATE shadow_reference_head SET evidence_id = NULL, valid_until = NULL,
                            status = 'REFERENCE_UNAVAILABLE' WHERE scope = ?
                        """, scope);
                assertThat(jdbc.queryForObject(status, String.class, scope, chain.calculationConfigHash(), CALL,
                        chain.cutoffAt().getEpochSecond(), chain.cutoffAt().getNano(), chain.knowledgeCut().getEpochSecond(),
                        chain.knowledgeCut().getNano())).isEqualTo("REFERENCE_OR_SCOPE_UNAVAILABLE");
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_chain_latest_eligible", Integer.class)).isZero();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_contract_observation", Integer.class)).isEqualTo(4);
                contractListener.stop();
                contractListener.start();
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                        assertThat(contractListener.getAssignedPartitions()).contains(new TopicPartition(topics.contracts(), 0)));
                assertThat(jdbc.queryForObject("SELECT count(*) FROM shadow_contract_observation", Integer.class)).isEqualTo(4);
            } finally {
                contractListener.stop();
                chainListener.stop();
            }
        } finally {
            registry.close();
        }
    }

    @Test
    void committedIngressRebalancesAndRestoresOnAnEmptyStateDirectory() throws Exception {
        String namespace = "qfae-shadow-it-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(2);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS, CANDLES, CORRECTED)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1",
                        "transaction.state.log.num.partitions", "2", "offsets.topic.num.partitions", "2",
                        "group.initial.rebalance.delay.ms", "0", "auto.create.topics.enable", "false"));
        try {
            startIsolatedBroker(broker);
            broker.addTopics(topics.all().stream().map(name -> new NewTopic(name, 2, (short) 1))
                    .toArray(NewTopic[]::new));
            String servers = broker.getBrokersAsString();
            String app = namespace + "-v1-" + plan.epoch();
            try (var first = streams(servers, namespace, "first", plan, topics);
                 var second = streams(servers, namespace, "second", plan, topics);
                 var producer = new KafkaProducer<>(Map.of("bootstrap.servers", servers, "transactional.id", app + "-fixture",
                             "transaction.timeout.ms", 10_000), Serdes.String().serializer(), Serdes.ByteArray().serializer());
                 var admin = Admin.create(Map.of("bootstrap.servers", servers));
                 var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", servers, "isolation.level", "read_committed"),
                         Serdes.String().deserializer(), Serdes.ByteArray().deserializer())) {
                first.start();
                second.start();
                await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                    assertThat(first.state()).isEqualTo(KafkaStreams.State.RUNNING);
                    assertThat(second.state()).isEqualTo(KafkaStreams.State.RUNNING);
                    assertThat(taskCount(first)).isPositive();
                    assertThat(taskCount(second)).isPositive();
                });

                var fixture = fixture("frozen-normalized-tick.json");
                producer.initTransactions();
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), SPOT.toString(), JSON.writeValueAsBytes(fixture)))
                        .get(10, TimeUnit.SECONDS);
                producer.abortTransaction();
                ((ObjectNode) fixture.get("metadata")).put("eventId", UUID.randomUUID().toString());
                producer.beginTransaction();
                var accepted = producer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), SPOT.toString(), JSON.writeValueAsBytes(fixture)))
                        .get(10, TimeUnit.SECONDS);
                var rejected = producer.send(new ProducerRecord<>(TICKS, 1, NOW.toEpochMilli(), SPOT.toString(), new byte[]{1}))
                        .get(10, TimeUnit.SECONDS);
                producer.commitTransaction();

                var outputs = List.of(new TopicPartition(topics.journal(), 0), new TopicPartition(topics.journal(), 1),
                        new TopicPartition(topics.rejected(), 0), new TopicPartition(topics.rejected(), 1));
                reader.assign(outputs);
                reader.seekToBeginning(outputs);
                var seen = new java.util.ArrayList<String>();
                await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                    reader.poll(Duration.ofMillis(200)).forEach(r -> seen.add(r.topic()));
                    assertThat(seen).containsExactlyInAnyOrder(topics.journal(), topics.rejected());
                    var offsets = admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                    assertThat(offsets.get(new TopicPartition(TICKS, 0)).offset()).isGreaterThan(accepted.offset());
                    assertThat(offsets.get(new TopicPartition(TICKS, 1)).offset()).isGreaterThan(rejected.offset());
                });

                var progressPartitions = List.of(new TopicPartition(topics.progress(), 0),
                        new TopicPartition(topics.progress(), 1));
                reader.assign(progressPartitions);
                reader.seekToBeginning(progressPartitions);
                var routerReasons = new java.util.ArrayList<CanonicalObservation.Reason>();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    for (var output : reader.poll(Duration.ofMillis(200))) {
                        var progress = JSON.readValue(output.value(), ShadowTopology.Progress.class);
                        if (progress.stage().equals("router")) routerReasons.add(progress.disposition());
                    }
                    assertThat(routerReasons).contains(CanonicalObservation.Reason.ACCEPTED);
                });
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(TICKS, 1, NOW.toEpochMilli(), SPOT.toString(),
                        JSON.writeValueAsBytes(fixture))).get(10, TimeUnit.SECONDS);
                ((ObjectNode) fixture.get("metadata")).put("canonicalInstrumentId", CALL.toString()).put("instrumentToken", 201);
                ((ObjectNode) fixture.get("payload")).put("instrumentToken", 201);
                producer.send(new ProducerRecord<>(TICKS, 1, NOW.toEpochMilli(), CALL.toString(),
                        JSON.writeValueAsBytes(fixture))).get(10, TimeUnit.SECONDS);
                producer.commitTransaction();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    for (var output : reader.poll(Duration.ofMillis(200))) {
                        var progress = JSON.readValue(output.value(), ShadowTopology.Progress.class);
                        if (progress.stage().equals("router")) routerReasons.add(progress.disposition());
                    }
                    assertThat(routerReasons).contains(CanonicalObservation.Reason.DUPLICATE,
                            CanonicalObservation.Reason.CONFLICTING_EVENT);
                });

                var bar = fixture("frozen-candle.json");
                var progressReasons = new java.util.ArrayList<CanonicalObservation.Reason>();
                producer.beginTransaction();
                var original = producer.send(new ProducerRecord<>(CANDLES, 0, NOW.toEpochMilli(), CALL.toString(),
                        envelope("CANDLE_ONE_MINUTE", bar, bar, 0, null))).get(10, TimeUnit.SECONDS);
                producer.commitTransaction();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    for (var output : reader.poll(Duration.ofMillis(200))) {
                        var progress = JSON.readValue(output.value(), ShadowTopology.Progress.class);
                        if (progress.stage().equals("shard") && progress.source().topic().equals(CANDLES)
                                && progress.source().offset() == original.offset()) progressReasons.add(progress.disposition());
                    }
                    assertThat(progressReasons).contains(CanonicalObservation.Reason.ACCEPTED);
                });
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(CORRECTED, 0, NOW.toEpochMilli(), CALL.toString(),
                        envelope("CANDLE_CORRECTED", bar, bar, 2, UUID.randomUUID()))).get(10, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(CORRECTED, 0, NOW.toEpochMilli(), CALL.toString(),
                        envelope("CANDLE_CORRECTED", bar, bar, 1, UUID.randomUUID()))).get(10, TimeUnit.SECONDS);
                producer.commitTransaction();

                int totalTasks = taskCount(first) + taskCount(second);
                first.close(Duration.ofSeconds(10));
                await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> assertThat(taskCount(second)).isEqualTo(totalTasks));
                await().ignoreException(org.apache.kafka.streams.errors.InvalidStateStoreException.class)
                        .atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertRestored(second, plan));
                second.close(Duration.ofSeconds(10));
            }

            try (var restarted = streams(servers, namespace, "clean", plan, topics)) {
                restarted.start();
                await().ignoreException(org.apache.kafka.streams.errors.InvalidStateStoreException.class)
                        .atMost(Duration.ofSeconds(40)).untilAsserted(() -> assertRestored(restarted, plan));
            }
        } finally {
            broker.destroy();
        }
    }

    @Test
    void failedIngressCannotExposeOutputOrAdvanceSourceBeforeCommit() throws Exception {
        String namespace = "qfae-shadow-fault-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(2);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS, CANDLES, CORRECTED)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1",
                        "transaction.state.log.num.partitions", "2", "offsets.topic.num.partitions", "2",
                        "group.initial.rebalance.delay.ms", "0", "auto.create.topics.enable", "false"));
        var failedAfterForward = new java.util.concurrent.atomic.AtomicBoolean();
        var fault = new SimpleMeterRegistry() {
            @Override
            protected Counter newCounter(Meter.Id id) {
                if (id.getName().equals("qfae.shadow.outcomes") && "ingress".equals(id.getTag("stage"))) {
                    return new CumulativeCounter(id) {
                        @Override
                        public void increment(double amount) {
                            failedAfterForward.set(true);
                            throw new IllegalStateException("Injected after forwarding and before source commit");
                        }
                    };
                }
                return super.newCounter(id);
            }
        };
        try {
            startIsolatedBroker(broker);
            broker.addTopics(topics.all().stream().map(name -> new NewTopic(name, 2, (short) 1))
                    .toArray(NewTopic[]::new));
            String servers = broker.getBrokersAsString();
            String app = namespace + "-v1-" + plan.epoch();
            try (var first = streams(servers, namespace, "fault", plan, topics, fault);
                 var producer = new KafkaProducer<>(Map.of("bootstrap.servers", servers),
                         Serdes.String().serializer(), Serdes.ByteArray().serializer());
                 var admin = Admin.create(Map.of("bootstrap.servers", servers));
                 var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", servers, "isolation.level", "read_committed"),
                         Serdes.String().deserializer(), Serdes.ByteArray().deserializer())) {
                first.setUncaughtExceptionHandler(err -> StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
                first.start();
                await().atMost(Duration.ofSeconds(35)).until(() -> first.state() == KafkaStreams.State.RUNNING);
                var input = producer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), SPOT.toString(),
                        JSON.writeValueAsBytes(fixture("frozen-normalized-tick.json")))).get(10, TimeUnit.SECONDS);
                await().atMost(Duration.ofSeconds(20)).until(() -> failedAfterForward.get()
                        && first.state() == KafkaStreams.State.ERROR);
                List<TopicPartition> output = List.of(new TopicPartition(topics.journal(), 0),
                        new TopicPartition(topics.journal(), 1));
                reader.assign(output);
                reader.seekToBeginning(output);
                assertThat(reader.poll(Duration.ofMillis(750)).count()).isZero();
                TopicPartition inputPartition = new TopicPartition(TICKS, 0);
                var previous = admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS).get(inputPartition);
                assertThat(previous == null || previous.offset() <= input.offset()).isTrue();

                try (var restarted = streams(servers, namespace, "fault-restarted", plan, topics)) {
                    restarted.start();
                    var received = new java.util.ArrayList<ShadowTopology.JournalEntry>();
                    await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
                        for (var record : reader.poll(Duration.ofMillis(250))) {
                            received.add(JSON.readValue(record.value(), ShadowTopology.JournalEntry.class));
                        }
                        assertThat(received).hasSize(1);
                        assertThat(received.getFirst().observation().source().offset()).isEqualTo(input.offset());
                        assertThat(admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata()
                                .get(5, TimeUnit.SECONDS).get(inputPartition).offset()).isGreaterThan(input.offset());
                    });
                }
            }
        } finally {
            fault.close();
            broker.destroy();
        }
    }

    private KafkaStreams streams(String servers, String namespace, String directory, RoutingPlan plan,
                                 ShadowTopology.Topics topics) {
        return streams(servers, namespace, directory, plan, topics, new SimpleMeterRegistry());
    }

    private KafkaStreams streams(String servers, String namespace, String directory, RoutingPlan plan,
                                 ShadowTopology.Topics topics, SimpleMeterRegistry metrics) {
        var settings = new ShadowConfiguration.Settings(servers, namespace, state.resolve("fixture-manifest.json"),
                state.resolve(directory), true, 1, 32, Duration.ofHours(1), 4_294_967_296L, List.of(TICKS, CANDLES, CORRECTED));
        var properties = ShadowRuntime.configuration(settings, plan.epoch());
        properties.put("consumer.session.timeout.ms", 8_000);
        properties.put("consumer.heartbeat.interval.ms", 2_000);
        return new KafkaStreams(new ShadowTopology(JSON, references(), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                metrics, "isolated-broker-fixture", 32, Duration.ofHours(1)).build(TICKS, CANDLES, CORRECTED),
                properties);
    }

    private static int taskCount(KafkaStreams streams) {
        return streams.metadataForLocalThreads().stream().mapToInt(thread -> thread.activeTasks().size()).sum();
    }

    private static void assertRestored(KafkaStreams streams, RoutingPlan plan) throws java.io.IOException {
        assertThat(streams.state()).isEqualTo(KafkaStreams.State.RUNNING);
        for (var shard : plan.placements().keySet()) {
            var store = streams.store(StoreQueryParameters.fromNameAndType(ShadowTopology.TIMELINES,
                    QueryableStoreTypes.<String, byte[]>keyValueStore()).withPartition(plan.placements().get(shard)));
            assertThat(ShardQuoteStore.readHistory(store, plan.route(shard) + "/" + SPOT, JSON).observations())
                    .isNotEmpty();
        }
        var firstShard = new RoutingPlan.Shard(SPOT, EXPIRY, 10);
        var versions = streams.store(StoreQueryParameters.fromNameAndType(ShadowTopology.CANDLES,
                QueryableStoreTypes.<String, byte[]>windowStore()).withPartition(0));
        var restored = versions.fetch(plan.route(firstShard) + "/" + CALL + "/kite/201/ONE_MINUTE", START.toEpochMilli());
        assertThat(restored).isNotNull();
        assertThat(JSON.readValue(restored, ShadowTopology.StoredBar.class).sequence()).isEqualTo(2);
    }
}
