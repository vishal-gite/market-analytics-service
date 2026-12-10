package com.marketanalytics.ingestion.shadow;

import static com.marketanalytics.ingestion.shadow.ShadowFoundationTest.*;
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

@EnabledIfSystemProperty(named = "s2.shadow.kafka-test", matches = "true")
class ShadowKafkaRuntimeTest {
    @TempDir Path state;

    @Test
    void committedIngressRebalancesAndRestoresOnAnEmptyStateDirectory() throws Exception {
        String namespace = "s2-shadow-it-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(2);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS, CORRECTED)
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
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(CORRECTED, 0, NOW.toEpochMilli(), CALL.toString(),
                        envelope("CANDLE_CORRECTED", bar, bar, 2, UUID.randomUUID()))).get(10, TimeUnit.SECONDS);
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
        String namespace = "s2-shadow-fault-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(2);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS, CORRECTED)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1",
                        "transaction.state.log.num.partitions", "2", "offsets.topic.num.partitions", "2",
                        "group.initial.rebalance.delay.ms", "0", "auto.create.topics.enable", "false"));
        var failedAfterForward = new java.util.concurrent.atomic.AtomicBoolean();
        var fault = new SimpleMeterRegistry() {
            @Override
            protected Counter newCounter(Meter.Id id) {
                if (id.getName().equals("analytics.shadow.outcomes") && "ingress".equals(id.getTag("stage"))) {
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
                state.resolve(directory), true, 1, 32, Duration.ofHours(1), 4_294_967_296L, List.of(TICKS, CORRECTED));
        var properties = ShadowRuntime.configuration(settings, plan.epoch());
        properties.put("consumer.session.timeout.ms", 8_000);
        properties.put("consumer.heartbeat.interval.ms", 2_000);
        return new KafkaStreams(new ShadowTopology(JSON, references(), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                metrics, "isolated-broker-fixture", 32, Duration.ofHours(1)).build(TICKS, CORRECTED),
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
