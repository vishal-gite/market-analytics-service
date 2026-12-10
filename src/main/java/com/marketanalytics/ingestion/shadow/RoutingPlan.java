package com.marketanalytics.ingestion.shadow;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/** Fixed placement for an epoch. The partition prefix is parsed by the Kafka partitioner. */
public record RoutingPlan(String epoch, int partitions, BigDecimal strikeBucketWidth,
                          Map<Shard, Integer> placements) {
    public record Shard(UUID underlyingId, LocalDate expiry, long bucket) {
        public String key() {
            return underlyingId + "/" + expiry + "/" + bucket;
        }
    }
    public record Placement(Shard shard, int partition) {}

    public RoutingPlan {
        placements = Map.copyOf(placements);
        if (!epoch.matches("[a-z0-9-]{1,24}") || partitions < 1 || partitions > 128
                || strikeBucketWidth.signum() <= 0 || placements.isEmpty() || placements.size() > 2048
                || placements.values().stream().anyMatch(partition -> partition < 0 || partition >= partitions)) {
            throw new IllegalArgumentException("Invalid shadow routing plan");
        }
    }

    public static RoutingPlan from(String epoch, int partitions, BigDecimal bucketWidth, List<Placement> rows) {
        return new RoutingPlan(epoch, partitions, bucketWidth,
                rows.stream().collect(Collectors.toUnmodifiableMap(Placement::shard, Placement::partition)));
    }

    Shard optionShard(Binding binding) {
        return new Shard(binding.underlyingId(), binding.expiry(),
                binding.strike().divide(strikeBucketWidth, 0, RoundingMode.FLOOR).longValueExact());
    }

    void validateReferences(ReferenceSnapshot.Manifest manifest) {
        var fanout = placements.keySet().stream()
                .collect(Collectors.groupingBy(Shard::underlyingId, Collectors.counting()));
        long stateKeys = 0;
        for (ReferenceSnapshot.Entry entry : manifest.entries()) {
            Binding binding = entry.binding();
            if (binding.product() == Product.OPTION) {
                if (!placements.containsKey(optionShard(binding))) {
                    throw new IllegalArgumentException("Eligible option lacks a shard placement");
                }
                stateKeys++;
            } else {
                long targets = fanout.getOrDefault(binding.underlyingId(), 0L);
                if (targets > 64) {
                    throw new IllegalArgumentException("Underlying context fan-out exceeds 64 shards");
                }
                stateKeys += targets;
            }
        }
        if (stateKeys > 20_000) {
            throw new IllegalArgumentException("Shadow deployment exceeds the partition-state key budget");
        }
    }

    String route(Shard shard) {
        Integer partition = placements.get(shard);
        if (partition == null) {
            throw new IllegalArgumentException("Shard absent from routing plan");
        }
        return partition + "|" + epoch + "|" + shard.key();
    }
}
