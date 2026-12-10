package com.marketanalytics.ingestion.shadow;

import static com.marketanalytics.ingestion.shadow.CanonicalObservation.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

final class ShadowTopology {
    static final String SEEN = "source-identities-v1";
    static final String CANDLES = "candle-versions-v1";
    static final String TIMELINES = "quote-timelines-v1";
    static final String QUOTE_COUNTS = "quote-counts-v1";
    static final String PROGRESS = "route-progress-v1";
    static final String CONTEXT = "context-latest-v1";
    private static final List<String> STAGES = List.of("ingress", "router", "context", "shard");
    private static final List<String> PROCESSORS = List.of("decode-v1", "route-v1", "context-owner-v1", "shard-owner-v1");
    private static final Duration CANDLE_RETENTION = Duration.ofDays(7);

    record Topics(String journal, String rejected, String context, String shards, String progress) {
        static Topics from(String namespace, String epoch) {
            String prefix = namespace + ".v1." + epoch + ".";
            return new Topics(prefix + "journal", prefix + "disposition", prefix + "context",
                    prefix + "shard-input", prefix + "progress");
        }
        java.util.List<String> all() {
            return java.util.List.of(journal, rejected, context, shards, progress);
        }
    }
    record Coordinate(String topic, int partition, long offset) {}
    record Progress(int version, String stage, String epoch, Coordinate position, Coordinate upstream,
                    Coordinate source, UUID observationId, String route, Reason disposition) {}
    record Routed(int version, String planFingerprint, CanonicalObservation observation,
                  Coordinate contextVersion, Coordinate routerVersion) {}
    record JournalEntry(int version, String planFingerprint, CanonicalObservation observation) {}
    record Seen(String fingerprint) {}
    record StoredBar(int sequence, UUID correctionId, Candle original, Candle current, String reason, Instant appliedAt,
                     Coordinate source, UUID observationId) {
        boolean sameRevision(StoredBar other) {
            return sequence == other.sequence && java.util.Objects.equals(correctionId, other.correctionId)
                    && java.util.Objects.equals(original, other.original) && current.equals(other.current)
                    && java.util.Objects.equals(reason, other.reason) && java.util.Objects.equals(appliedAt, other.appliedAt);
        }
    }

    private final ObjectMapper json;
    private final MbdcObservationDecoder decoder;
    private final RoutingPlan plan;
    private final Topics topics;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final String fingerprint;
    private final int history;
    private final Duration dedupRetention;
    private final Map<UUID, List<RoutingPlan.Shard>> contextTargets;
    private final Map<String, RoutingPlan.Shard> shardsByRoute;

    ShadowTopology(ObjectMapper json, ReferenceSnapshot references, RoutingPlan plan, Topics topics,
                   Clock clock, MeterRegistry metrics, String fingerprint, int history, Duration dedupRetention) {
        this.json = json;
        this.decoder = new MbdcObservationDecoder(json, references);
        this.plan = plan;
        this.topics = topics;
        this.clock = clock;
        this.metrics = metrics;
        this.fingerprint = fingerprint;
        this.history = history;
        this.dedupRetention = dedupRetention;
        this.contextTargets = plan.placements().keySet().stream()
                .sorted(java.util.Comparator.comparing(RoutingPlan.Shard::key))
                .collect(Collectors.groupingBy(RoutingPlan.Shard::underlyingId));
        this.shardsByRoute = plan.placements().keySet().stream()
                .collect(Collectors.toUnmodifiableMap(plan::route, shard -> shard));
    }

    Topology build(String... sources) {
        Topology topology = new Topology()
                .addSource("mbdc-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), sources)
                .addProcessor("decode-v1", Ingress::new, "mbdc-source-v1")
                .addSink("journal-v1", topics.journal(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "decode-v1")
                .addSource("canonical-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.journal())
                .addProcessor("route-v1", Router::new, "canonical-source-v1")
                .addSink("context-sink-v1", topics.context(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "route-v1")
                .addSource("context-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.context())
                .addProcessor("context-owner-v1", ContextOwner::new, "context-source-v1")
                .addSink("router-shards-v1", topics.shards(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "route-v1")
                .addSink("context-shards-v1", topics.shards(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "context-owner-v1")
                .addSource("shard-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(), topics.shards())
                .addProcessor("shard-owner-v1", ShardOwner::new, "shard-source-v1")
                .addSink("disposition-v1", topics.rejected(), Serdes.String().serializer(), Serdes.ByteArray().serializer(), "decode-v1");
        for (int i = 0; i < STAGES.size(); i++) {
            String stage = STAGES.get(i);
            String processor = PROCESSORS.get(i);
            topology.addSink(stage + "-progress-v1", topics.progress(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), processor)
                    .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(epochStoreName(stage)),
                            Serdes.String(), Serdes.String()), processor);
        }
        return topology
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(SEEN, dedupRetention,
                        Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()), "route-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(CONTEXT),
                        Serdes.String(), Serdes.ByteArray()), "context-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(TIMELINES),
                        Serdes.String(), Serdes.ByteArray()), "shard-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(QUOTE_COUNTS),
                        Serdes.String(), Serdes.Long()), "shard-owner-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(PROGRESS),
                        Serdes.String(), Serdes.Long()), "shard-owner-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(CANDLES, CANDLE_RETENTION,
                        Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()), "shard-owner-v1");
    }

    static String epochStoreName(String stage) {
        return stage + "-epoch-contract-v1";
    }

    private Integer partition(String topic, String key, byte[] value, int partitionCount) {
        int partition = Integer.parseInt(key.substring(0, key.indexOf('|')));
        if (partitionCount != plan.partitions() || partition < 0 || partition >= partitionCount) {
            throw new IllegalStateException("Shadow route does not match topic partitions");
        }
        return partition;
    }

    private abstract class Stage extends ContextualProcessor<String, byte[], String, byte[]> {
        private final String stage;
        private KeyValueStore<String, String> epochStore;

        Stage(String stage) {
            this.stage = stage;
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            epochStore = context.getStateStore(epochStoreName(stage));
            // Task restore precedes first processing; validation also occurs after restore.
        }

        void verifyEpoch() {
            String restored = epochStore.get("fingerprint");
            if (restored == null) {
                epochStore.put("fingerprint", fingerprint);
            } else if (!fingerprint.equals(restored)) {
                throw new IllegalStateException("Routing or reference contract changed within the same shadow epoch");
            }
        }

        Coordinate coordinate() {
            RecordMetadata metadata = context().recordMetadata().orElseThrow();
            return new Coordinate(metadata.topic(), metadata.partition(), metadata.offset());
        }

        void send(String sink, String key, Object value, long timestamp) {
            context().forward(new Record<>(key, encode(value), timestamp), sink);
        }

        void progress(String route, Coordinate upstream, Coordinate source, UUID observationId,
                      Reason disposition, long timestamp) {
            Coordinate position = coordinate();
            send(stage + "-progress-v1", stage + "/" + position.topic() + "/" + position.partition() + "/" + route,
                    new Progress(1, stage, plan.epoch(), position, upstream, source, observationId, route, disposition), timestamp);
            metrics.counter("analytics.shadow.outcomes", "stage", stage, "reason", disposition.name()).increment();
        }

        void route(RoutingPlan.Shard shard, CanonicalObservation observation, Coordinate contextVersion, long ts) {
            send(stage + "-shards-v1", plan.route(shard),
                    new Routed(1, fingerprint, observation, contextVersion, coordinate()), ts);
            metrics.counter("analytics.shadow.routed", "kind", contextVersion == null ? "option" : "context").increment();
        }
    }

    private final class Ingress extends Stage {
        Ingress() {
            super("ingress");
        }

        @Override
        public void process(Record<String, byte[]> record) {
            verifyEpoch();
            Coordinate source = coordinate();
            Instant at = clock.instant();
            var result = metrics.timer("analytics.shadow.decode").record(() -> decoder.decode(
                    new MbdcObservationDecoder.Input(source.topic(), source.partition(), source.offset(),
                            record.key(), record.timestamp()), record.value(), at));
            if (result.observation() != null) {
                var observation = result.observation();
                send("journal-v1", observation.source().eventId().toString(),
                        new JournalEntry(1, fingerprint, observation), record.timestamp());
                progress("", source, source, observation.id(), observation.quality().reason(), record.timestamp());
            } else {
                send("disposition-v1", source.topic() + "/" + source.partition() + "/" + source.offset(),
                        result.disposition(), record.timestamp());
                progress("", source, source, null, result.disposition().reason(), record.timestamp());
            }
        }
    }

    private final class Router extends Stage {
        private WindowStore<String, byte[]> seen;

        Router() {
            super("router");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            seen = context.getStateStore(SEEN);
        }

        @Override
        public void process(Record<String, byte[]> record) {
            verifyEpoch();
            CanonicalObservation observation = journalObservation(record.value());
            var source = observation.source();
            Coordinate original = new Coordinate(source.topic(), source.partition(), source.offset());
            if (!source.eventId().toString().equals(record.key())) {
                throw new IllegalStateException("Journal record is not keyed by source event UUID");
            }
            Reason decision = apply(observation, record.timestamp());
            progress("", original, original, observation.id(), decision, record.timestamp());
        }

        private Reason apply(CanonicalObservation observation, long ts) {
            String key = observation.source().eventId().toString();
            var clocks = observation.clocks();
            String content = MbdcObservationDecoder.digest(encode(java.util.Arrays.asList(observation.instrument(),
                    observation.body(), clocks.marketAt(), clocks.exchangeAt(), clocks.lastTradeAt(),
                    clocks.providerAt(), clocks.upstreamReceivedAt(), clocks.upstreamPublishedAt(), clocks.source())));
            Instant knownAt = observation.clocks().knownAt();
            try (var versions = seen.fetch(key, knownAt.minus(dedupRetention), knownAt.plus(dedupRetention))) {
                if (versions.hasNext()) {
                    var previous = versions.next();
                    return read(previous.value, Seen.class).fingerprint().equals(content)
                            ? Reason.DUPLICATE : Reason.CONFLICTING_EVENT;
                }
            }
            seen.put(key, encode(new Seen(content)), knownAt.toEpochMilli());
            if (!observation.quality().eligible()) {
                return observation.quality().reason();
            }
            if (observation.instrument().product() == Product.OPTION) {
                RoutingPlan.Shard shard = plan.optionShard(observation.instrument());
                if (!plan.placements().containsKey(shard)) {
                    return Reason.MISSING_REFERENCE;
                }
                route(shard, observation, null, ts);
            } else {
                send("context-sink-v1", observation.instrument().underlyingId().toString(),
                        new JournalEntry(1, fingerprint, observation), ts);
            }
            return Reason.ACCEPTED;
        }
    }

    private final class ContextOwner extends Stage {
        private KeyValueStore<String, byte[]> latest;

        ContextOwner() {
            super("context");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            latest = context.getStateStore(CONTEXT);
        }

        @Override
        public void process(Record<String, byte[]> record) {
            verifyEpoch();
            CanonicalObservation observation = journalObservation(record.value());
            Coordinate version = coordinate();
            if (observation.body() instanceof Quote) {
                String key = observation.instrument().canonicalId().toString();
                byte[] previous = latest.get(key);
                if (previous == null || ShardHistory.ORDER.compare(observation, journalObservation(previous)) > 0) {
                    latest.put(key, record.value());
                }
            }
            for (RoutingPlan.Shard shard : contextTargets.getOrDefault(observation.instrument().underlyingId(), List.of())) {
                route(shard, observation, version, record.timestamp());
            }
            Coordinate source = origin(observation);
            progress(record.key(), source, source, observation.id(), Reason.ACCEPTED, record.timestamp());
        }
    }

    private final class ShardOwner extends Stage {
        private ShardQuoteStore quotes;
        private WindowStore<String, byte[]> candles;
        private KeyValueStore<String, Long> prefixes;

        ShardOwner() {
            super("shard");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            quotes = new ShardQuoteStore(context.getStateStore(TIMELINES), context.getStateStore(QUOTE_COUNTS), history);
            candles = context.getStateStore(CANDLES);
            prefixes = context.getStateStore(PROGRESS);
        }

        @Override
        public void process(Record<String, byte[]> record) {
            verifyEpoch();
            Routed routed = read(record.value(), Routed.class);
            if (routed.version() != 1 || !fingerprint.equals(routed.planFingerprint())
                    || partition(topics.shards(), record.key(), record.value(), plan.partitions()) != coordinate().partition()) {
                throw new IllegalStateException("Wrong shadow route epoch or partition");
            }
            var instrument = routed.observation().instrument();
            requireObservation(routed.observation());
            var shard = shardsByRoute.get(record.key());
            boolean matches = shard != null && (instrument.product() == Product.OPTION
                    ? routed.contextVersion() == null && shard.equals(plan.optionShard(instrument))
                    : routed.contextVersion() != null && topics.context().equals(routed.contextVersion().topic())
                            && shard.underlyingId().equals(instrument.underlyingId()));
            if (!matches || !routed.observation().quality().eligible()) {
                throw new IllegalStateException("Observation cannot enter the selected shard");
            }
            String key = record.key() + "/" + routed.observation().instrument().canonicalId();
            Reason decision = apply(key, routed.observation(), record.value());
            Coordinate position = coordinate();
            // This is the task's processed shard-topic position, not an upstream completeness watermark.
            prefixes.put("shard-input", position.offset() + 1);
            progress(record.key(), routed.routerVersion(), origin(routed.observation()), routed.observation().id(),
                    decision, record.timestamp());
        }

        private Reason apply(String key, CanonicalObservation observation, byte[] routed) {
            if (observation.body() instanceof Quote) {
                return quotes.put(key, observation, routed);
            }
            var correction = observation.body() instanceof Correction value ? value : null;
            var bar = correction == null ? (Candle) observation.body() : correction.correctedCandle();
            long bucket = bar.bucketStartTime().toEpochMilli();
            if (bar.bucketStartTime().isBefore(observation.clocks().knownAt().minus(CANDLE_RETENTION))) {
                return Reason.OUTSIDE_RETENTION;
            }
            String bucketKey = candleKey(key, observation.instrument(), bar.timeFrame());
            byte[] raw = candles.fetch(bucketKey, bucket);
            StoredBar previous = raw == null ? null : read(raw, StoredBar.class);
            Coordinate source = origin(observation);
            StoredBar next = correction == null ? new StoredBar(0, null, null, bar, null, null, source, observation.id())
                    : new StoredBar(correction.correctionSequence(), correction.correctionId(),
                            correction.originalCandle(), bar, correction.reason(), correction.appliedAt(), source, observation.id());
            if (previous != null) {
                if (next.sequence() < previous.sequence()) {
                    return Reason.STALE_CORRECTION;
                }
                if (next.sequence() == previous.sequence() || next.correctionId() != null
                        && next.correctionId().equals(previous.correctionId())) {
                    return next.sameRevision(previous) ? Reason.DUPLICATE : Reason.CONFLICTING_CORRECTION;
                }
            }
            candles.put(bucketKey, encode(next), bucket);
            return Reason.ACCEPTED;
        }
    }

    static String candleKey(String shardInstrument, Binding instrument, String timeFrame) {
        return shardInstrument + "/" + instrument.provider() + "/" + instrument.providerToken() + "/" + timeFrame;
    }

    private static Coordinate origin(CanonicalObservation observation) {
        var source = observation.source();
        return new Coordinate(source.topic(), source.partition(), source.offset());
    }

    private CanonicalObservation journalObservation(byte[] bytes) {
        JournalEntry entry = read(bytes, JournalEntry.class);
        if (entry.version() != 1 || !fingerprint.equals(entry.planFingerprint())) {
            throw new IllegalStateException("Wrong shadow journal epoch");
        }
        requireObservation(entry.observation());
        return entry.observation();
    }

    private static void requireObservation(CanonicalObservation observation) {
        if (observation.version() != 1) {
            throw new IllegalStateException("Unsupported internal canonical observation version");
        }
    }

    private byte[] encode(Object value) {
        try {
            return json.writeValueAsBytes(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode shadow data", e);
        }
    }

    private <T> T read(byte[] data, Class<T> type) {
        try {
            return json.readValue(data, type);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Cannot restore or decode shadow data", e);
        }
    }
}
