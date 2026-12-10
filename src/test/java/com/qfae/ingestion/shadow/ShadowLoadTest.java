package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.ShadowFoundationTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.boot.actuate.health.Status;

@EnabledIfSystemProperty(named = "qfae.shadow.load-test", matches = "true")
class ShadowLoadTest {
    @TempDir Path state;

    @Test
    void pacedSpotFanoutReachesBothShards() throws Exception {
        int count = Integer.getInteger("qfae.shadow.load-count", 2_000);
        int rate = Integer.getInteger("qfae.shadow.load-rate", 1_000);
        assertThat(count).isBetween(1, 100_000);
        assertThat(rate).isBetween(1, 25_000);
        String namespace = "qfae-shadow-load-" + UUID.randomUUID().toString().substring(0, 8);
        var plan = routing(2);
        var topics = ShadowTopology.Topics.from(namespace, plan.epoch());
        var broker = new EmbeddedKafkaKraftBroker(1, 2, TICKS)
                .brokerProperties(Map.of("transaction.state.log.replication.factor", "1",
                        "transaction.state.log.min.isr", "1", "offsets.topic.replication.factor", "1",
                        "transaction.state.log.num.partitions", "2", "offsets.topic.num.partitions", "2",
                        "group.initial.rebalance.delay.ms", "0", "auto.create.topics.enable", "false"));
        try {
            startIsolatedBroker(broker);
            broker.addTopics(topics.all().stream().map(name -> new NewTopic(name, 2, (short) 1)
                            .configs(Map.of("retention.bytes", "134217728", "retention.ms", "3600000",
                                    "cleanup.policy", "delete")))
                    .toArray(NewTopic[]::new));
            var settings = new ShadowConfiguration.Settings(broker.getBrokersAsString(), namespace,
                    state.resolve("fixture.json"), state.resolve("streams"), true, 2, 32, Duration.ofHours(1),
                    4_294_967_296L, List.of(TICKS));
            var serde = Serdes.String();
            var bytes = Serdes.ByteArray();
            var metrics = new SimpleMeterRegistry();
            var topology = new ShadowTopology(JSON, references(), plan, topics, Clock.fixed(NOW, ZoneOffset.UTC),
                    metrics, "load-fixture", 32, Duration.ofHours(1)).build(TICKS);
            var runtime = new ShadowRuntime(settings, plan, topics, topology, metrics);
            try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", broker.getBrokersAsString()),
                         serde.serializer(), bytes.serializer());
                 var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", broker.getBrokersAsString(),
                         "isolation.level", "read_committed"), serde.deserializer(), bytes.deserializer())) {
                runtime.start();
                await().atMost(Duration.ofSeconds(30)).until(() -> runtime.health().getStatus().equals(Status.UP));
                var partitions = new ArrayList<TopicPartition>();
                for (String topic : List.of(topics.progress(), topics.journal())) {
                    partitions.add(new TopicPartition(topic, 0));
                    partitions.add(new TopicPartition(topic, 1));
                }
                reader.assign(partitions);
                reader.seekToBeginning(partitions);
                var events = prebuild(count);
                long[] sentAt = new long[count];
                long[] lastShardSeen = new long[count];
                int[] shardsSeen = new int[count];
                long start = System.nanoTime();
                long cpuStart = ProcessHandle.current().info().totalCpuDuration().orElse(Duration.ZERO).toMillis();
                long allocatedStart = totalAllocation();
                long gcStart = gcMillis();
                int sent = 0;
                int committedShards = 0;
                int journals = 0;
                int unexpected = 0;
                int outsideHistory = 0;
                long journalBytes = 0;
                long lastOutput = start;
                long completedAtLastSubmission = -1;
                long deadline = start + Duration.ofSeconds(90).toNanos()
                        + (long) count * 1_000_000_000L / rate;
                while (System.nanoTime() < deadline && (journals < count || committedShards < 2 * count)) {
                    while (sent < count && System.nanoTime() >= start + (long) sent * 1_000_000_000L / rate) {
                        sentAt[sent] = System.nanoTime();
                        producer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(), SPOT.toString(), events.get(sent)));
                        sent++;
                        if (sent == count) completedAtLastSubmission = committedShards;
                    }
                    for (var record : reader.poll(Duration.ofMillis(1))) {
                        if (record.topic().equals(topics.journal())) {
                            journals++;
                            journalBytes += record.serializedValueSize();
                            continue;
                        }
                        var progress = JSON.readValue(record.value(), ShadowTopology.Progress.class);
                        if (progress.disposition() == CanonicalObservation.Reason.OUTSIDE_QUOTE_HISTORY
                                && progress.stage().equals("shard")) {
                            outsideHistory++;
                        } else if (progress.disposition() != CanonicalObservation.Reason.ACCEPTED
                                && progress.disposition() != CanonicalObservation.Reason.RETAINED_WITH_EVICTION) {
                            unexpected++;
                        }
                        if (progress.stage().equals("shard")) {
                            int index = Math.toIntExact(progress.source().offset());
                            shardsSeen[index]++;
                            committedShards++;
                            lastOutput = lastShardSeen[index] = System.nanoTime();
                        }
                    }
                    if (sent < count) {
                        LockSupport.parkNanos(100_000);
                    }
                }
                assertThat(journals).isEqualTo(count);
                assertThat(committedShards).isEqualTo(2 * count);
                assertThat(shardsSeen).containsOnly(2);
                assertThat(unexpected).isZero();
                long sourceBytes = events.stream().mapToLong(value -> value.length).sum();
                long[] latency = new long[count];
                for (int i = 0; i < count; i++) {
                    latency[i] = lastShardSeen[i] - sentAt[i];
                }
                java.util.Arrays.sort(latency);
                long cpu = ProcessHandle.current().info().totalCpuDuration().orElse(Duration.ZERO).toMillis() - cpuStart;
                System.out.printf(java.util.Locale.ROOT,
                        "SHADOW_LOAD events=%d planned_hz=%d submitted_hz=%.1f committed_shard_rate=%.1f "
                                + "source_mean_bytes=%d journal_mean_bytes=%d fanout=%d unexpected=%d outside_history=%d "
                                + "p50_ms=%.2f p95_ms=%.2f p99_ms=%.2f p99_9_ms=%.2f max_ms=%.2f cpu_ms=%d%n",
                        count, rate, count * 1e9 / (sentAt[count - 1] - start),
                        committedShards * 1e9 / (lastOutput - start), sourceBytes / count, journalBytes / count,
                        committedShards / count, unexpected, outsideHistory, percentile(latency, .50), percentile(latency, .95),
                        percentile(latency, .99), percentile(latency, .999), percentile(latency, 1), cpu);
                var decode = metrics.get("qfae.shadow.decode").timer();
                var cold = metrics.get("qfae.shadow.context.cold.lookup").timer();
                var routed = metrics.get("qfae.shadow.route.encode").tag("stage", "context").timer();
                assertThat(routed.count()).isEqualTo(count);
                long allocatedEnd = totalAllocation();
                System.out.printf(java.util.Locale.ROOT,
                        "SHADOW_PROFILE decoded=%d mean_decode_us=%.2f context_cold_reads=%d "
                                + "context_cold_ms=%.2f shard_dispositions_at_last_submit=%d "
                                + "drain_ms=%.2f process_allocated_bytes=%d gc_ms=%d context_route_encodes=%d%n",
                        decode.count(), decode.mean(TimeUnit.MICROSECONDS), cold.count(), cold.totalTime(TimeUnit.MILLISECONDS),
                        completedAtLastSubmission, Math.max(0, lastOutput - sentAt[count - 1]) / 1e6,
                        allocatedStart < 0 || allocatedEnd < 0 ? -1 : allocatedEnd - allocatedStart, gcMillis() - gcStart,
                        routed.count());
                runtime.stop();
                var source = new TopicPartition(TICKS, 0);
                String group = namespace + "-v1-" + plan.epoch();
                long expired = producer.send(new ProducerRecord<>(TICKS, 0, NOW.toEpochMilli(),
                        SPOT.toString(), events.getFirst())).get().offset();
                try (var admin = Admin.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
                    var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
                    assertThat(committed.get(source).offset()).isEqualTo(count);
                    admin.deleteRecords(Map.of(source, RecordsToDelete.beforeOffset(expired + 1))).all().get();
                    runtime.start();
                    assertThat(runtime.health().getStatus()).isEqualTo(Status.DOWN);
                    assertThat(runtime.health().getDetails()).containsEntry("reason", "RETAINED_INPUT_GAP");
                    assertThat(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
                            .get(source).offset()).isEqualTo(count);
                    String abandonedNamespace = namespace + "-lost";
                    var abandoned = ShadowTopology.Topics.from(abandonedNamespace, plan.epoch());
                    broker.addTopics(abandoned.all().stream().map(name -> new NewTopic(name, 2, (short) 1)
                                    .configs(Map.of("retention.bytes", "134217728", "retention.ms", "3600000",
                                            "cleanup.policy", "delete")))
                            .toArray(NewTopic[]::new));
                    producer.send(new ProducerRecord<>(abandoned.progress(), 0, "prior-output", new byte[]{1}))
                            .get();
                    var resumeSettings = new ShadowConfiguration.Settings(settings.bootstrapServers(), abandonedNamespace,
                            state.resolve("fixture.json"), state.resolve("resume"), false, 2, 32, Duration.ofHours(1),
                            4_294_967_296L, List.of(TICKS));
                    var abandonedTopology = new ShadowTopology(JSON, references(), plan, abandoned,
                            Clock.fixed(NOW, ZoneOffset.UTC), metrics, "load-fixture", 32, Duration.ofHours(1)).build(TICKS);
                    var resume = new ShadowRuntime(resumeSettings, plan, abandoned, abandonedTopology, metrics);
                    try {
                        resume.start();
                        assertThat(resume.health().getDetails()).containsEntry("reason", "RETAINED_INPUT_GAP");
                    } finally {
                        resume.stop();
                    }
                }
            } finally {
                runtime.stop();
                metrics.close();
            }
        } finally {
            broker.destroy();
        }
    }

    private static long totalAllocation() {
        var threads = java.lang.management.ManagementFactory.getThreadMXBean();
        return threads instanceof com.sun.management.ThreadMXBean profiler && profiler.isThreadAllocatedMemoryEnabled()
                ? profiler.getTotalThreadAllocatedBytes() : -1L;
    }

    private static long gcMillis() {
        return java.lang.management.ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> Math.max(0, bean.getCollectionTime())).sum();
    }

    private static List<byte[]> prebuild(int count) throws Exception {
        var events = new ArrayList<byte[]>(count);
        var fixture = fixture("frozen-normalized-tick.json");
        var metadata = (ObjectNode) fixture.get("metadata");
        for (int i = 0; i < count; i++) {
            metadata.put("eventId", new UUID(0, i + 1L).toString());
            events.add(JSON.writeValueAsBytes(fixture));
        }
        return events;
    }

    private static double percentile(long[] sorted, double quantile) {
        return sorted[(int) Math.ceil(sorted.length * quantile) - 1] / 1_000_000.0;
    }
}
