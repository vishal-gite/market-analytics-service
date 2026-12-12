package com.qfae.ingestion.shadow;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaStreamsMetrics;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription.Source;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.SmartLifecycle;

final class ShadowRuntime implements SmartLifecycle, HealthIndicator {
    private static final Logger log = LoggerFactory.getLogger(ShadowRuntime.class);
    private final ShadowConfiguration.Settings settings;
    private final RoutingPlan plan;
    private final ShadowTopology.Topics topics;
    private final Topology topology;
    private final MeterRegistry metrics;
    private final java.util.List<String> additionalTopics;
    private final Map<String, String> topicIds;
    private final ShadowConfiguration.Deployment deployment;
    private volatile KafkaStreams streams;
    private KafkaStreamsMetrics kafkaMetrics;
    private volatile String startupFailure;

    private static final class RetainedInputGap extends IllegalStateException {}

    ShadowRuntime(ShadowConfiguration.Settings settings, RoutingPlan plan, ShadowTopology.Topics topics,
                  Topology topology, MeterRegistry metrics) {
        this(settings, plan, topics, topology, metrics, java.util.List.of(), Map.of());
    }

    ShadowRuntime(ShadowConfiguration.Settings settings, RoutingPlan plan, ShadowTopology.Topics topics,
                  Topology topology, MeterRegistry metrics, java.util.List<String> additionalTopics,
                  Map<String, String> topicIds) {
        this(settings, plan, topics, topology, metrics, additionalTopics, topicIds, null);
    }

    ShadowRuntime(ShadowConfiguration.Settings settings, RoutingPlan plan, ShadowTopology.Topics topics,
                  Topology topology, MeterRegistry metrics, java.util.List<String> additionalTopics,
                  Map<String, String> topicIds, ShadowConfiguration.Deployment deployment) {
        this.settings = settings;
        this.plan = plan;
        this.topics = topics;
        this.topology = topology;
        this.metrics = metrics;
        this.additionalTopics = java.util.List.copyOf(additionalTopics);
        this.topicIds = Map.copyOf(topicIds);
        this.deployment = deployment;
    }

    static Properties configuration(ShadowConfiguration.Settings settings, String epoch) {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, settings.namespace() + "-v1-" + epoch);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers());
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, settings.stateDirectory().toString());
        properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, settings.threads());
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 50);
        properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG),
                settings.bootstrapFromEarliest() ? "earliest" : "none");
        properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG), false);
        properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.MAX_POLL_RECORDS_CONFIG), 250);
        return properties;
    }

    @Override
    public synchronized void start() {
        if (streams != null) {
            return;
        }
        try {
            boolean fresh = checkTopics();
            Properties properties = configuration(settings, plan.epoch());
            if (!fresh) {
                properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "none");
            }
            KafkaStreams candidate = new KafkaStreams(topology, properties);
            candidate.setUncaughtExceptionHandler(error -> {
                metrics.counter("qfae.shadow.stream.errors").increment();
                log.error("Shadow task stopped ({})", error.getClass().getSimpleName());
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
            });
            candidate.setGlobalStateRestoreListener(new StateRestoreListener() {
                private final Map<String, Long> started = new ConcurrentHashMap<>();

                @Override
                public void onRestoreStart(TopicPartition partition, String store, long start, long end) {
                    metrics.counter("qfae.shadow.restore.started").increment();
                    started.put(store + "/" + partition, System.nanoTime());
                }

                @Override
                public void onBatchRestored(TopicPartition partition, String store, long offset, long restored) {
                    metrics.counter("qfae.shadow.restore.records").increment(restored);
                }

                @Override
                public void onRestoreEnd(TopicPartition partition, String store, long total) {
                    metrics.counter("qfae.shadow.restore.completed").increment();
                    Long startedAt = started.remove(store + "/" + partition);
                    if (startedAt != null) {
                        metrics.timer("qfae.shadow.restore.time").record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS);
                    }
                }

                @Override
                public void onRestoreSuspended(TopicPartition partition, String store, long restored) {
                    started.remove(store + "/" + partition);
                    metrics.counter("qfae.shadow.restore.suspended").increment();
                }
            });
            streams = candidate;
            kafkaMetrics = new KafkaStreamsMetrics(candidate);
            kafkaMetrics.bindTo(metrics);
            candidate.start();
            startupFailure = null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            startupFailure = "Interrupted";
            stop();
        } catch (Exception e) {
            startupFailure = e instanceof RetainedInputGap ? "RETAINED_INPUT_GAP" : e.getClass().getSimpleName();
            stop();
            log.error("Shadow startup rejected ({}). Check broker topics and deployment configuration", startupFailure);
        }
    }

    private boolean checkTopics() throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", settings.bootstrapServers(),
                "request.timeout.ms", 5_000, "default.api.timeout.ms", 5_000))) {
            Map<String, Integer> expected = new HashMap<>();
            var owned = new java.util.ArrayList<>(topics.all());
            owned.addAll(additionalTopics);
            owned.forEach(topic -> expected.put(topic, plan.partitions()));
            settings.sourceTopics().forEach(topic -> expected.put(topic, null));
            var descriptions = admin.describeTopics(expected.keySet()).allTopicNames().get(6, TimeUnit.SECONDS);
            if (!additionalTopics.isEmpty() && !topicIds.keySet().containsAll(expected.keySet())) {
                throw new IllegalStateException("Missing chain-cut topic identity attestation");
            }
            checkTopicIds(descriptions);
            for (var entry : descriptions.entrySet()) {
                Integer partitions = expected.get(entry.getKey());
                if (partitions != null && entry.getValue().partitions().size() != partitions) {
                    throw new IllegalStateException("Shadow topic partition count mismatch");
                }
            }
            var resources = owned.stream().map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic)).toList();
            DescribeConfigsResult result = admin.describeConfigs(resources);
            long total = 0;
            for (var entry : result.all().get(6, TimeUnit.SECONDS).entrySet()) {
                var config = entry.getValue();
                long retentionBytes = Long.parseLong(config.get("retention.bytes").value());
                long retentionMs = Long.parseLong(config.get("retention.ms").value());
                if (retentionBytes <= 0 || retentionMs <= 0 || !"delete".equals(config.get("cleanup.policy").value())) {
                    throw new IllegalStateException("Shadow data topics require explicit delete retention bounds");
                }
                long replicas = descriptions.get(entry.getKey().name()).partitions().stream()
                        .mapToLong(partition -> partition.replicas().size()).sum();
                total = Math.addExact(total, Math.multiplyExact(retentionBytes, replicas));
            }
            if (total > settings.topicBudgetBytes()) {
                throw new IllegalStateException("Shadow topic retention exceeds configured storage budget");
            }
            String group = settings.namespace() + "-v1-" + plan.epoch();
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(6, TimeUnit.SECONDS);
            var starts = new HashMap<TopicPartition, OffsetSpec>();
            for (var description : descriptions.values()) {
                for (var partition : description.partitions()) {
                    starts.put(new TopicPartition(description.name(), partition.partition()), OffsetSpec.earliest());
                }
            }
            var retained = admin.listOffsets(starts).all().get(6, TimeUnit.SECONDS);
            for (var position : committed.entrySet()) {
                var start = retained.get(position.getKey());
                if (start == null || position.getValue().offset() < start.offset()) {
                    throw new RetainedInputGap();
                }
            }
            starts.replaceAll((partition, ignored) -> OffsetSpec.latest());
            var ends = admin.listOffsets(starts).all().get(6, TimeUnit.SECONDS);
            for (var end : ends.entrySet()) {
                var partition = end.getKey();
                var offset = committed.get(partition);
                if (offset != null && offset.offset() > end.getValue().offset()) throw new RetainedInputGap();
                if (!committed.isEmpty() && offset == null && end.getValue().offset() > 0
                        && !partition.topic().equals(topics.progress()) && !partition.topic().equals(topics.rejected())
                        && !partition.topic().endsWith(".cut-lifecycle")
                        && !partition.topic().endsWith(".cut-admit")
                        && !partition.topic().endsWith(".candle-evidence")
                        && !partition.topic().endsWith(".v2-realized")
                        && !partition.topic().endsWith(".v2-contract")
                        && (additionalTopics.isEmpty() || !partition.topic().equals(additionalTopics.getLast()))) {
                    throw new RetainedInputGap();
                }
            }
            if (committed.isEmpty()) {
                if (ends.entrySet().stream().anyMatch(end -> owned.contains(end.getKey().topic())
                        && (additionalTopics.isEmpty() || !end.getKey().topic().equals(additionalTopics.getFirst()))
                        && !end.getKey().topic().endsWith(".cut-admit")
                        && end.getValue().offset() != 0)) {
                    throw new RetainedInputGap();
                }
            }
            if (!committed.isEmpty()) {
                var changelogs = topology.describe().subtopologies().stream().flatMap(t -> t.nodes().stream())
                        .filter(org.apache.kafka.streams.TopologyDescription.Processor.class::isInstance)
                        .map(org.apache.kafka.streams.TopologyDescription.Processor.class::cast)
                        .flatMap(p -> p.stores().stream()).map(store -> group + "-" + store + "-changelog").distinct().toList();
                checkTopicIds(admin.describeTopics(changelogs).allTopicNames().get(6, TimeUnit.SECONDS));
                initializeEmptyInputs(admin, group, committed, retained, ends);
            }
            return committed.isEmpty();
        }
    }

    private void initializeEmptyInputs(Admin admin, String group, Map<TopicPartition, OffsetAndMetadata> committed,
                                       Map<TopicPartition, ListOffsetsResultInfo> retained,
                                       Map<TopicPartition, ListOffsetsResultInfo> ends)
            throws Exception {
        var inputs = topology.describe().subtopologies().stream().flatMap(t -> t.nodes().stream())
                .filter(Source.class::isInstance).map(Source.class::cast)
                .flatMap(source -> source.topicSet().stream()).collect(java.util.stream.Collectors.toSet());
        var emptyInputs = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (var entry : ends.entrySet()) {
            var partition = entry.getKey();
            if (!inputs.contains(partition.topic()) || committed.containsKey(partition)) continue;
            if (!settings.bootstrapFromEarliest() || !topicIds.containsKey(partition.topic())
                    || retained.get(partition).offset() != 0 || entry.getValue().offset() != 0) {
                throw new RetainedInputGap();
            }
            emptyInputs.put(partition, new OffsetAndMetadata(0));
        }
        if (emptyInputs.isEmpty()) return;
        // Kafka refuses an offset change for subscribed partitions while the group has active members.
        // Only never-used, attested inputs are initialized. Every existing offset remains untouched.
        admin.alterConsumerGroupOffsets(group, emptyInputs).all().get(6, TimeUnit.SECONDS);
        metrics.counter("qfae.shadow.bootstrap.empty.inputs").increment(emptyInputs.size());
    }

    private void checkTopicIds(Map<String, org.apache.kafka.clients.admin.TopicDescription> descriptions) {
        descriptions.forEach((topic, description) -> {
            String expected = topicIds.get(topic);
            if (expected != null && (description.topicId().equals(org.apache.kafka.common.Uuid.ZERO_UUID)
                    || !expected.equals(description.topicId().toString()))) {
                throw new IllegalStateException("Kafka topic identity differs from deployment attestation");
            }
        });
    }

    ShadowConfiguration.Settings settings() { return settings; }
    ShadowConfiguration.Deployment deployment() { return deployment; }
    RoutingPlan plan() { return plan; }
    ShadowTopology.Topics topics() { return topics; }
    Map<String, String> topicIds() { return topicIds; }

    @Override
    public synchronized void stop() {
        KafkaStreams current = streams;
        streams = null;
        if (current != null) {
            current.close(new KafkaStreams.CloseOptions().timeout(Duration.ofSeconds(15)).leaveGroup(true));
        }
        if (kafkaMetrics != null) {
            kafkaMetrics.close();
            kafkaMetrics = null;
        }
    }

    @Override
    public boolean isRunning() {
        KafkaStreams current = streams;
        return current != null && current.state().isRunningOrRebalancing();
    }

    @Override
    public Health health() {
        KafkaStreams current = streams;
        if (current == null) {
            return Health.down().withDetail("reason", startupFailure == null ? "not started" : startupFailure).build();
        }
        KafkaStreams.State state = current.state();
        return (state == KafkaStreams.State.RUNNING ? Health.up() : Health.outOfService())
                .withDetail("streams", state.name())
                .withDetail("mode", "shadow")
                .withDetail("routingEpoch", plan.epoch())
                .withDetail("referenceEvidence", "immutable manifest loaded")
                .build();
    }
}
