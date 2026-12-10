package com.marketanalytics.ingestion.shadow;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;

/** Bounded control-plane reader. Sequential committed fences compose across the existing EOS stages. */
final class BrokerCutAttestor {
    private static final Duration BROKER_DEADLINE = Duration.ofSeconds(2);
    private final String group;
    private final Map<String, String> topicIds;
    private final Clock clock;

    BrokerCutAttestor(String group, Map<String, String> topicIds, Clock clock) {
        this.group = group;
        this.topicIds = Map.copyOf(topicIds);
        this.clock = clock;
    }

    CausalPrefix attest(Admin admin, KafkaConsumer<byte[], byte[]> reader, ChainCut cut,
                        List<String> sources, ShadowTopology.Topics topics) throws Exception {
        if (clock.instant().isBefore(cut.knowledgeCut())) {
            throw new IllegalArgumentException("Cannot attest future knowledge");
        }
        var fences = new ArrayList<CausalPrefix.Fence>();
        fences.addAll(fence(admin, reader, cut.deadline(), CausalPrefix.Stage.SOURCE, sources));
        fences.addAll(fence(admin, reader, cut.deadline(), CausalPrefix.Stage.JOURNAL, List.of(topics.journal())));
        fences.addAll(fence(admin, reader, cut.deadline(), CausalPrefix.Stage.CONTEXT, List.of(topics.context())));
        var shardFences = fence(admin, reader, cut.deadline(), CausalPrefix.Stage.SHARD, List.of(topics.shards()));
        fences.addAll(shardRecordFences(reader, cut.deadline(), shardFences));
        var retained = reader.beginningOffsets(fences.stream().map(CausalPrefix.Fence::coordinate).toList(), BROKER_DEADLINE);
        if (fences.stream().anyMatch(f -> retained.get(f.coordinate()) != f.retainedStart())) {
            throw new IllegalStateException("Retention changed while attesting cut");
        }
        var verified = partitions(admin, java.util.stream.Stream.concat(sources.stream(),
                java.util.stream.Stream.of(topics.journal(), topics.context(), topics.shards())).toList());
        if (!new java.util.HashSet<>(verified).equals(retained.keySet())) {
            throw new IllegalStateException("Topic partition set changed during prefix attestation");
        }
        return new CausalPrefix(cut.knowledgeCut(), fences);
    }

    /** Consumer-group offsets can advance over non-data records. Match shard-local state to visible records only. */
    private List<CausalPrefix.Fence> shardRecordFences(KafkaConsumer<byte[], byte[]> reader, Instant deadline,
                                                       List<CausalPrefix.Fence> brokerFences) {
        var partitions = brokerFences.stream().map(CausalPrefix.Fence::coordinate).toList();
        reader.assign(partitions);
        reader.resume(partitions);
        var starts = new HashMap<TopicPartition, Long>();
        var last = new HashMap<TopicPartition, Long>();
        var result = new ArrayList<CausalPrefix.Fence>();
        for (var fence : brokerFences) {
            long start = Math.max(fence.retainedStart(), fence.stableEndExclusive() - 256);
            starts.put(fence.coordinate(), start);
            reader.seek(fence.coordinate(), start);
        }
        var remaining = new ArrayList<>(brokerFences);
        while (!remaining.isEmpty() && clock.instant().isBefore(deadline)) {
            var records = reader.poll(Duration.ofMillis(75));
            var finished = new ArrayList<CausalPrefix.Fence>();
            for (var fence : remaining) {
                var partition = fence.coordinate();
                for (var record : records.records(partition)) {
                    if (record.offset() < fence.stableEndExclusive()) last.put(partition, record.offset() + 1);
                }
                if (reader.position(partition, BROKER_DEADLINE) < fence.stableEndExclusive()) continue;
                Long applied = last.get(partition);
                if (applied == null && starts.get(partition) != fence.retainedStart()) {
                    throw new IllegalStateException("Visible shard tail is outside the bounded control-record scan");
                }
                result.add(new CausalPrefix.Fence(fence.stage(), fence.topic(), fence.partition(), fence.topicId(),
                        fence.retainedStart(), fence.stableEndExclusive(), applied == null ? fence.retainedStart() : applied));
                reader.pause(List.of(partition));
                finished.add(fence);
            }
            remaining.removeAll(finished);
        }
        if (!remaining.isEmpty()) throw new IllegalStateException("Cannot read visible shard tail before cutoff deadline");
        return List.copyOf(result);
    }

    private List<CausalPrefix.Fence> fence(Admin admin, KafkaConsumer<byte[], byte[]> reader,
                                          Instant deadline, CausalPrefix.Stage stage, List<String> names) throws Exception {
        var partitions = partitions(admin, names);
        var begins = reader.beginningOffsets(partitions, BROKER_DEADLINE);
        var request = new HashMap<TopicPartition, OffsetSpec>();
        for (var partition : partitions) request.put(partition, OffsetSpec.latest());
        var ends = admin.listOffsets(request, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                .all().get(2, TimeUnit.SECONDS);
        var awaiting = new ArrayList<>(partitions);
        var complete = new ArrayList<CausalPrefix.Fence>();
        reader.assign(partitions);
        while (!awaiting.isEmpty() && clock.instant().isBefore(deadline)) {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS);
            var batch = new ArrayList<TopicPartition>();
            for (var partition : awaiting) {
                long begin = begins.get(partition);
                long end = ends.get(partition).offset();
                OffsetAndMetadata member = committed.get(partition);
                if (end < begin || member != null && member.offset() < begin) {
                    throw new IllegalStateException("Retained input gap");
                }
                long next = member == null ? begin : member.offset();
                if (next >= end) {
                    complete.add(new CausalPrefix.Fence(stage, partition.topic(), partition.partition(),
                            topicIds.get(partition.topic()), begin, end, Math.min(next, end)));
                } else {
                    reader.seek(partition, next);
                    batch.add(partition);
                }
            }
            awaiting.removeIf(p -> !batch.contains(p));
            if (batch.isEmpty()) break;
            reader.pause(partitions);
            reader.resume(batch);
            var pending = reader.poll(Duration.ofMillis(75));
            for (var partition : batch) {
                long target = ends.get(partition).offset();
                // Poll advances through control/aborted offsets. Any visible user record below the fence still
                // requires the application group to commit it, regardless of this observer's position.
                if (pending.records(partition).stream().noneMatch(record -> record.offset() < target)
                        && reader.position(partition, BROKER_DEADLINE) >= target) {
                    long start = begins.get(partition);
                    var position = committed.get(partition);
                    complete.add(new CausalPrefix.Fence(stage, partition.topic(), partition.partition(),
                            topicIds.get(partition.topic()), start, target, position == null ? start : position.offset()));
                    awaiting.remove(partition);
                }
            }
            if (!awaiting.isEmpty()) Thread.sleep(50);
        }
        if (!awaiting.isEmpty()) throw new IllegalStateException("Application group has unapplied visible input");
        return complete.stream().sorted(Comparator.comparing(CausalPrefix.Fence::topic)
                .thenComparingInt(CausalPrefix.Fence::partition)).toList();
    }

    private List<TopicPartition> partitions(Admin admin, List<String> names) throws Exception {
        var descriptions = admin.describeTopics(names).allTopicNames().get(2, TimeUnit.SECONDS);
        var partitions = new ArrayList<TopicPartition>();
        for (var entry : descriptions.entrySet()) {
            if (!entry.getValue().topicId().toString().equals(topicIds.get(entry.getKey()))) {
                throw new IllegalStateException("Topic identity changed before prefix attestation");
            }
            for (var partition : entry.getValue().partitions()) {
                partitions.add(new TopicPartition(entry.getKey(), partition.partition()));
            }
        }
        if (partitions.isEmpty() || partitions.size() > 128) throw new IllegalStateException("Prefix partition budget");
        return partitions;
    }
}
