package com.marketanalytics.ingestion.shadow;

import java.time.Instant;
import java.util.List;
import org.apache.kafka.common.TopicPartition;

/** Broker-log proof for a bounded retained prefix. It makes no claim about upstream emission completeness. */
record CausalPrefix(Instant knowledgeCut, List<Fence> fences) {
    enum Stage { SOURCE, JOURNAL, CONTEXT, SHARD }

    record Fence(Stage stage, String topic, int partition, String topicId, long retainedStart,
                 long stableEndExclusive, long appliedNext) {
        Fence {
            if (stage == null || topic == null || topicId == null || partition < 0 || retainedStart < 0
                    || stableEndExclusive < retainedStart || appliedNext < retainedStart) {
                throw new IllegalArgumentException("Invalid retained prefix fence");
            }
        }

        TopicPartition coordinate() { return new TopicPartition(topic, partition); }
        boolean covers(CanonicalObservation.Source source) {
            return stage == Stage.SOURCE && topic.equals(source.topic()) && partition == source.partition()
                    && source.offset() >= retainedStart && source.offset() < stableEndExclusive
                    && source.offset() < appliedNext;
        }
    }

    CausalPrefix {
        fences = List.copyOf(fences);
        var immutable = fences;
        if (knowledgeCut == null || fences.isEmpty() || fences.size() > 512
                || fences.stream().map(Fence::coordinate).distinct().count() != fences.size()
                || java.util.Arrays.stream(Stage.values()).anyMatch(stage -> immutable.stream().noneMatch(f -> f.stage() == stage))) {
            throw new IllegalArgumentException("Incomplete broker prefix proof");
        }
    }

    boolean covers(CanonicalObservation observation) {
        return observation.clocks().knownAt() != null && !observation.clocks().knownAt().isAfter(knowledgeCut)
                && fences.stream().anyMatch(fence -> fence.covers(observation.source()));
    }

    boolean shardApplied(String topic, int partition, long position) {
        return fences.stream().anyMatch(f -> f.stage() == Stage.SHARD && f.topic().equals(topic)
                && f.partition() == partition && f.appliedNext() <= position);
    }

    boolean encompasses(CausalPrefix earlier) {
        if (!knowledgeCut.equals(earlier.knowledgeCut()) || fences.size() != earlier.fences().size()) return false;
        var indexed = fences.stream().collect(java.util.stream.Collectors.toMap(Fence::coordinate, fence -> fence));
        return earlier.fences().stream().allMatch(old -> {
            var next = indexed.get(old.coordinate());
            return next != null && next.stage() == old.stage() && next.topicId().equals(old.topicId())
                    && next.retainedStart() <= old.retainedStart() && next.stableEndExclusive() >= old.stableEndExclusive()
                    && next.appliedNext() >= old.appliedNext();
        });
    }
}
