package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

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
    static final String DIRTY_CUTS = "dirty-chain-cuts-v1";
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
    record CutTopics(String requests, String work, String lifecycle, String admissions, String certified,
                     String volatilityWork, String volatility, String contracts, String observations) {
        static CutTopics from(String namespace, String epoch) {
            String prefix = namespace + ".v1." + epoch + ".";
            return new CutTopics(prefix + "cut-requests", prefix + "cut-work", prefix + "cut-lifecycle",
                    prefix + "cut-admit", prefix + "cut-certified", prefix + "volatility-work",
                    prefix + "v2-realized", prefix + "v2-contract", prefix + "v2-chain");
        }
        List<String> all() { return List.of(requests, work, lifecycle, admissions, certified, volatilityWork, volatility, contracts, observations); }
    }
    record CutLifecycle(String requestId, String stage, String disposition, String reason, Coordinate position) {}
    record Progress(int version, String stage, String epoch, Coordinate position, Coordinate upstream,
                    Coordinate source, UUID observationId, String route, Reason disposition) {}
    record Routed(int version, String planFingerprint, CanonicalObservation observation,
                  Coordinate contextVersion, Coordinate routerVersion) {}
    record JournalEntry(int version, String planFingerprint, CanonicalObservation observation) {}
    record Seen(String fingerprint) {}
    record StoredBar(int sequence, UUID correctionId, Candle original, Candle current, String reason, Instant appliedAt,
                     Coordinate source, UUID observationId, CanonicalObservation latest, boolean conflicting) {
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
    private final ReferenceSnapshot references;
    private CutTopics cutTopics;
    private List<ChainCut.Automatic> autoCuts = List.of();
    private Map<UUID, List<Integer>> autoByUnderlying = Map.of();
    private Map<UUID, List<VolatilityCutWork.Policy>> volatilityPolicies = Map.of();

    ShadowTopology(ObjectMapper json, ReferenceSnapshot references, RoutingPlan plan, Topics topics,
                   Clock clock, MeterRegistry metrics, String fingerprint, int history, Duration dedupRetention) {
        this.json = json;
        this.references = references;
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

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, String... sources) {
        return buildCuts(additions, coordinator, List.of(), List.of(), false, sources);
    }

    Topology buildCuts(CutTopics additions, ChainCutCoordinator coordinator, List<ChainCut.Automatic> schedules,
                       List<VolatilityCutWork.Policy> volatility, boolean causal, String... sources) {
        cutTopics = additions;
        autoCuts = List.copyOf(schedules);
        if (autoCuts.size() > 64) throw new IllegalArgumentException("Too many automatic cut policies");
        autoByUnderlying = java.util.stream.IntStream.range(0, autoCuts.size()).boxed()
                .collect(Collectors.groupingBy(i -> autoCuts.get(i).underlying()));
        volatilityPolicies = volatility.stream().collect(Collectors.groupingBy(VolatilityCutWork.Policy::instrument));
        if (volatility.size() > 64 || volatility.size() != volatility.stream().distinct().count()
                || volatilityPolicies.values().stream().anyMatch(policies -> policies.size() > 4)) {
            throw new IllegalArgumentException("Too many live volatility policies");
        }
        Topology topology = build(sources);
        if (!volatilityPolicies.isEmpty()) {
            topology.addSink("volatility-work-v1", additions.volatilityWork(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "shard-owner-v1")
                    .addSink("volatility-intent-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "shard-owner-v1")
                    .addSource("volatility-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                            additions.volatilityWork())
                    .addProcessor("realized-volatility-v1", () -> new VolatilityCutWork(json, clock, metrics), "volatility-source-v1")
                    .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(VolatilityCutWork.REVISIONS,
                                    VolatilityCutWork.revisionRetention(), Duration.ofMillis(1), false),
                            Serdes.String(), Serdes.ByteArray()), "realized-volatility-v1")
                    .addSink("volatility-shadow-v2", additions.volatility(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "realized-volatility-v1")
                    .addSink("volatility-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                            Serdes.ByteArray().serializer(), "realized-volatility-v1");
        }
        if (!autoCuts.isEmpty()) {
            topology.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(DIRTY_CUTS),
                            Serdes.String(), Serdes.Long()), "shard-owner-v1")
                    .addSink("automatic-cut-v1", causal ? additions.admissions() : additions.requests(),
                            Serdes.String().serializer(), Serdes.ByteArray().serializer(), "shard-owner-v1");
        }
        topology.addSource("cut-requests-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                        additions.requests(), additions.certified())
                .addProcessor("capture-cut-v1", CutCapture::new, "cut-requests-v1")
                .connectProcessorAndStateStores("capture-cut-v1", TIMELINES, PROGRESS)
                .addSink("cut-fanout-v1", additions.requests(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        this::partition, "capture-cut-v1")
                .addSink("certified-cut-fanout-v1", additions.certified(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), this::partition, "capture-cut-v1")
                .addSink("cut-work-v1", additions.work(), Serdes.String().serializer(), Serdes.ByteArray().serializer(),
                        "capture-cut-v1")
                .addSink("cut-capture-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "capture-cut-v1")
                .addSource("cut-work-source-v1", Serdes.String().deserializer(), Serdes.ByteArray().deserializer(),
                        additions.work())
                .addProcessor("coordinate-cut-v1", () -> coordinator.worker(json, clock, metrics, additions.observations(), additions.contracts()),
                        "cut-work-source-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(ChainCutCoordinator.PENDING),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(ChainCutCoordinator.PRIOR),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(LiveIvHistory.STORE),
                        Serdes.String(), Serdes.ByteArray()), "coordinate-cut-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(ChainCutCoordinator.FINISHED,
                        Duration.ofMinutes(5), Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()),
                        "coordinate-cut-v1")
                .addStateStore(Stores.windowStoreBuilder(Stores.persistentWindowStore(ChainCutCoordinator.REVISIONS,
                        Duration.ofMinutes(5), Duration.ofMillis(1), false), Serdes.String(), Serdes.ByteArray()),
                        "coordinate-cut-v1")
                .addSink("chain-shadow-v2", additions.observations(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1")
                .addSink("contract-shadow-v2", additions.contracts(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1")
                .addSink("cut-worker-lifecycle-v1", additions.lifecycle(), Serdes.String().serializer(),
                        Serdes.ByteArray().serializer(), "coordinate-cut-v1");
        return topology;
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
        private final io.micrometer.core.instrument.Timer routeEncode;

        Stage(String stage) {
            this.stage = stage;
            routeEncode = metrics.timer("qfae.shadow.route.encode", "stage", stage);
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
            metrics.counter("qfae.shadow.outcomes", "stage", stage, "reason", disposition.name()).increment();
        }

        void route(List<RoutingPlan.Shard> shards, CanonicalObservation observation, Coordinate contextVersion, long ts) {
            if (shards.isEmpty()) return;
            var routed = new Routed(1, fingerprint, observation, contextVersion, coordinate());
            byte[] payload = routeEncode.record(() -> encode(routed));
            for (var shard : shards) {
                context().forward(new Record<>(plan.route(shard), payload, ts), stage + "-shards-v1");
            }
            metrics.counter("qfae.shadow.routed", "kind", contextVersion == null ? "option" : "context").increment(shards.size());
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
            var result = metrics.timer("qfae.shadow.decode").record(() -> decoder.decode(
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
                route(List.of(shard), observation, null, ts);
            } else {
                send("context-sink-v1", observation.instrument().underlyingId().toString(),
                        new JournalEntry(1, fingerprint, observation), ts);
            }
            return Reason.ACCEPTED;
        }
    }

    private final class ContextOwner extends Stage {
        private static final int HOT_CONTEXTS = 256;
        private KeyValueStore<String, byte[]> latest;
        private final java.util.LinkedHashMap<String, CanonicalObservation> hot =
                new java.util.LinkedHashMap<>(64, .75f, true);
        private final io.micrometer.core.instrument.Timer restoreLookup = metrics.timer("qfae.shadow.context.cold.lookup");

        ContextOwner() {
            super("context");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            latest = context.getStateStore(CONTEXT);
            hot.clear();
        }

        @Override
        public void process(Record<String, byte[]> record) {
            verifyEpoch();
            CanonicalObservation observation = journalObservation(record.value());
            Coordinate version = coordinate();
            if (observation.body() instanceof Quote) {
                String key = observation.instrument().canonicalId().toString();
                var previous = hot.get(key);
                if (previous == null) {
                    previous = restoreLookup.record(() -> {
                        byte[] persisted = latest.get(key);
                        return persisted == null ? null : journalObservation(persisted);
                    });
                }
                if (previous == null || ShardHistory.ORDER.compare(observation, previous) > 0) {
                    latest.put(key, record.value());
                    previous = observation;
                }
                hot.put(key, previous);
                if (hot.size() > HOT_CONTEXTS) hot.pollFirstEntry();
            }
            route(contextTargets.getOrDefault(observation.instrument().underlyingId(), List.of()), observation, version,
                    record.timestamp());
            Coordinate source = origin(observation);
            progress(record.key(), source, source, observation.id(), Reason.ACCEPTED, record.timestamp());
        }
    }

    private final class ShardOwner extends Stage {
        private ShardQuoteStore quotes;
        private WindowStore<String, byte[]> candles;
        private KeyValueStore<String, Long> prefixes;
        private KeyValueStore<String, Long> dirtyCuts;

        ShardOwner() {
            super("shard");
        }

        @Override
        public void init(ProcessorContext<String, byte[]> context) {
            super.init(context);
            quotes = new ShardQuoteStore(context.getStateStore(TIMELINES), context.getStateStore(QUOTE_COUNTS), history);
            candles = context.getStateStore(CANDLES);
            prefixes = context.getStateStore(PROGRESS);
            if (!autoCuts.isEmpty()) {
                dirtyCuts = context.getStateStore(DIRTY_CUTS);
                context.schedule(Duration.ofMillis(250), org.apache.kafka.streams.processor.PunctuationType.WALL_CLOCK_TIME,
                        this::dispatchAutomatic);
            }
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
            Reason decision = apply(key, record.key(), routed.observation(), record.value());
            Coordinate position = coordinate();
            // This is the task's processed shard-topic position, not an upstream completeness watermark.
            prefixes.put("shard-input", position.offset() + 1);
            progress(record.key(), routed.routerVersion(), origin(routed.observation()), routed.observation().id(),
                    decision, record.timestamp());
            if (dirtyCuts != null && routed.observation().body() instanceof Quote
                    && (decision == Reason.ACCEPTED || decision == Reason.RETAINED_WITH_EVICTION)) {
                dirty(routed.observation(), shard);
            }
        }

        private void dirty(CanonicalObservation observation, RoutingPlan.Shard shard) {
            var instrument = observation.instrument();
            for (int index : autoByUnderlying.getOrDefault(instrument.underlyingId(), List.of())) {
                var schedule = autoCuts.get(index);
                if (!shard.expiry().equals(schedule.expiry().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate())
                        || instrument.product() == Product.OPTION && !schedule.expiry().equals(observation.quality().effectiveExpiry())) continue;
                long epochSecond = observation.clocks().knownAt().getEpochSecond();
                long due = (Math.floorDiv(epochSecond, schedule.cadenceSeconds()) + 1) * schedule.cadenceSeconds();
                String key = Integer.toString(index);
                Long first = dirtyCuts.get(key);
                if (first == null) {
                    dirtyCuts.put(key, due);
                } else if (due > first) {
                    String trailingKey = key + "/trailing";
                    Long trailing = dirtyCuts.get(trailingKey);
                    if (trailing == null || due > trailing) dirtyCuts.put(trailingKey, due);
                }
            }
        }

        private void dispatchAutomatic(long now) {
            verifyEpoch();
            for (int index = 0; index < autoCuts.size(); index++) {
                String key = Integer.toString(index);
                Long due = dirtyCuts.get(key);
                Instant current = clock.instant();
                if (due == null || current.getEpochSecond() < due) continue;
                String trailingKey = key + "/trailing";
                Long trailing = dirtyCuts.get(trailingKey);
                if (trailing != null && trailing <= current.getEpochSecond()) due = trailing;
                var schedule = autoCuts.get(index);
                try {
                    var cut = schedule.at(plan.epoch(), references.generation(), Instant.ofEpochSecond(due));
                    if (!current.isAfter(cut.deadline())) {
                        send("automatic-cut-v1", cut.scope(), cut, now);
                    } else {
                        metrics.counter("qfae.shadow.cut.automatic", "result", "expired_optional_slot").increment();
                    }
                } catch (IllegalArgumentException expiredReference) {
                    metrics.counter("qfae.shadow.cut.automatic", "result", "ineligible_reference").increment();
                }
                if (trailing != null && trailing > due) dirtyCuts.put(key, trailing);
                else dirtyCuts.delete(key);
                if (trailing != null) dirtyCuts.delete(trailingKey);
            }
        }

        private Reason apply(String key, String route, CanonicalObservation observation, byte[] routed) {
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
            Reason decision = applyBar(bucketKey, bucket, route, observation, bar, correction);
            if (decision == Reason.DEFERRED_CORRECTION) return deferCorrection(bucketKey, bucket, observation);
            if (decision == Reason.ACCEPTED || decision == Reason.CONFLICTING_CORRECTION) drainCorrections(bucketKey, bucket, route);
            return decision;
        }

        private record PendingCorrections(List<CanonicalObservation> observations) {}

        private Reason deferCorrection(String bucketKey, long bucket, CanonicalObservation observation) {
            String key = bucketKey + "/pending";
            byte[] raw = candles.fetch(key, bucket);
            var pending = new java.util.ArrayList<CanonicalObservation>();
            if (raw != null) pending.addAll(read(raw, PendingCorrections.class).observations());
            if (pending.stream().anyMatch(existing -> existing.body().equals(observation.body()))) return Reason.DUPLICATE;
            if (pending.size() >= 32) return Reason.CORRECTION_BUFFER_FULL;
            pending.add(observation);
            candles.put(key, encode(new PendingCorrections(pending)), bucket);
            return Reason.DEFERRED_CORRECTION;
        }

        private void drainCorrections(String bucketKey, long bucket, String route) {
            String key = bucketKey + "/pending";
            byte[] raw = candles.fetch(key, bucket);
            if (raw == null) return;
            var deferred = read(raw, PendingCorrections.class).observations().stream()
                    .collect(java.util.stream.Collectors.groupingBy(o -> ((Correction) o.body()).correctionSequence(),
                            java.util.TreeMap::new, java.util.stream.Collectors.toList()));
            var pending = new java.util.ArrayList<CanonicalObservation>();
            for (var group : deferred.values()) {
                for (var observation : group) {
                    var correction = (Correction) observation.body();
                    var decision = applyBar(bucketKey, bucket, route, observation, correction.correctedCandle(), correction);
                    if (decision == Reason.DEFERRED_CORRECTION) pending.add(observation);
                    else {
                        var outcome = new Progress(1, "shard-correction", plan.epoch(), coordinate(), null,
                                origin(observation), observation.id(), route, decision);
                        send("shard-progress-v1", "shard-correction/" + route + "/" + observation.id(), outcome, clock.millis());
                        metrics.counter("qfae.shadow.outcomes", "stage", "shard-correction", "reason", decision.name()).increment();
                    }
                }
            }
            candles.put(key, pending.isEmpty() ? null : encode(new PendingCorrections(pending)), bucket);
        }

        private Reason applyBar(String bucketKey, long bucket, String route, CanonicalObservation observation, Candle bar, Correction correction) {
            byte[] raw = candles.fetch(bucketKey, bucket);
            StoredBar previous = raw == null ? null : read(raw, StoredBar.class);
            Coordinate source = origin(observation);
            var retained = volatilityPolicies.containsKey(observation.instrument().canonicalId()) ? observation : null;
            StoredBar next = correction == null ? new StoredBar(0, null, null, bar, null, null, source, observation.id(), retained, false)
                    : new StoredBar(correction.correctionSequence(), correction.correctionId(),
                            correction.originalCandle(), bar, correction.reason(), correction.appliedAt(), source, observation.id(), retained, false);
            if (previous != null) {
                if (next.sequence() < previous.sequence()) {
                    return Reason.STALE_CORRECTION;
                }
                if (next.sequence() == previous.sequence() || next.correctionId() != null
                        && next.correctionId().equals(previous.correctionId())) {
                    if (next.sameRevision(previous)) return Reason.DUPLICATE;
                    return dispute(bucketKey, bucket, route, observation, previous, retained != null);
                }
            }
            if (correction != null && previous != null && previous.conflicting()) {
                return Reason.UNVERIFIED_CORRECTION_PREDECESSOR;
            }
            if (correction != null && (previous == null || next.sequence() > (long) previous.sequence() + 1)) {
                return Reason.DEFERRED_CORRECTION;
            }
            if (correction != null && !VolatilityCutWork.sameCandle(previous.current(), next.original())) {
                if (consistentLateTick(correction)) {
                    return dispute(bucketKey, bucket, route, observation, previous, retained != null);
                }
                return Reason.UNVERIFIED_CORRECTION_PREDECESSOR;
            }
            candles.put(bucketKey, encode(next), bucket);
            if (retained != null && ownsVolatilityWindow(route, observation)) {
                enqueueVolatility(bucketKey, next, observation, correction != null);
            }
            return Reason.ACCEPTED;
        }

        private Reason dispute(String bucketKey, long bucket, String route, CanonicalObservation observation,
                               StoredBar previous, boolean hasVolatilityPolicy) {
            if (!previous.conflicting()) {
                var disputed = new StoredBar(previous.sequence(), previous.correctionId(), previous.original(), previous.current(),
                        previous.reason(), previous.appliedAt(), previous.source(), previous.observationId(), previous.latest(), true);
                candles.put(bucketKey, encode(disputed), bucket);
                if (hasVolatilityPolicy && ownsVolatilityWindow(route, observation)) enqueueVolatility(bucketKey, disputed, observation, true);
            }
            return Reason.CONFLICTING_CORRECTION;
        }

        private boolean consistentLateTick(Correction correction) {
            var original = correction.originalCandle();
            var revised = correction.correctedCandle();
            return "LATE_EXCHANGE_TICK_INSERTION".equals(correction.reason())
                    && original.open().compareTo(revised.open()) == 0 && original.close().compareTo(revised.close()) == 0
                    && original.volume() == revised.volume() && revised.tickCount() == (long) original.tickCount() + 1
                    && revised.high().compareTo(original.high()) >= 0 && revised.low().compareTo(original.low()) <= 0;
        }

        private boolean ownsVolatilityWindow(String route, CanonicalObservation observation) {
            if (observation.instrument().product() == Product.OPTION) return true;
            var targets = contextTargets.getOrDefault(observation.instrument().underlyingId(), List.of());
            return !targets.isEmpty() && route.equals(plan.route(targets.getFirst()));
        }

        private void enqueueVolatility(String bucketKey, StoredBar revised, CanonicalObservation observation,
                                       boolean correction) {
            var bar = revised.current();
            for (var policy : volatilityPolicies.get(observation.instrument().canonicalId())) {
                if (!policy.timeFrame().equals(bar.timeFrame())) continue;
                long seconds = Candle.nominalSeconds(bar.timeFrame());
                var start = bar.bucketStartTime();
                var ends = new java.util.ArrayList<StoredBar>();
                if (correction) {
                    try (var rows = candles.fetch(bucketKey, start, start.plusSeconds(seconds * (policy.bars() - 1)))) {
                        while (rows.hasNext()) ends.add(read(rows.next().value, StoredBar.class));
                    }
                } else {
                    ends.add(revised);
                }
                for (var last : ends) enqueueWindow(bucketKey, observation, policy, last.current(), seconds);
            }
        }

        private void enqueueWindow(String bucketKey, CanonicalObservation trigger, VolatilityCutWork.Policy policy,
                                   Candle last, long seconds) {
            var known = clock.instant();
            var first = last.bucketStartTime().minusSeconds(seconds * (policy.bars() - 1));
            var binding = trigger.instrument();
            var slots = new java.util.ArrayList<com.qfae.volatility.realized.PointInTimeVolatility.Slot>();
            if (!known.isBefore(last.bucketEndTime()) && references.sameSession(binding, first,
                    last.bucketEndTime().minusNanos(1), known)) {
                for (int i = 0; i < policy.bars(); i++) {
                    var start = first.plusSeconds(i * seconds);
                    var end = i == policy.bars() - 1 ? last.bucketEndTime() : start.plusSeconds(seconds);
                    slots.add(new com.qfae.volatility.realized.PointInTimeVolatility.Slot(start, end, "manifest-session"));
                }
            }
            if (slots.isEmpty()) {
                String id = CutIdentity.id("volatility-calendar-rejection", trigger.id(), policy, last.bucketEndTime()).toString();
                send("volatility-intent-lifecycle-v1", id,
                        new CutLifecycle(id, "volatility", "UNAVAILABLE", "WINDOW_OUTSIDE_ATTESTED_SESSION", origin(trigger)),
                        known.toEpochMilli());
                return;
            }
            var inputs = new java.util.ArrayList<CanonicalObservation>();
            var disputes = new java.util.TreeMap<Instant, Integer>();
            try (var rows = candles.fetch(bucketKey, first, last.bucketStartTime())) {
                while (rows.hasNext()) {
                    var row = read(rows.next().value, StoredBar.class);
                    if (row.conflicting()) disputes.put(row.current().bucketStartTime(), row.sequence());
                    else if (row.latest() != null) inputs.add(row.latest());
                }
            }
            var request = new com.qfae.volatility.realized.PointInTimeVolatility.Request(binding.canonicalId(),
                    binding.provider(), references.generation(), "live-journal/" + plan.epoch(),
                    policy.timeFrame() + "/" + policy.bars(), policy.timeFrame(),
                    com.qfae.volatility.realized.PointInTimeVolatility.Basis.ADJACENT_INTRADAY,
                    last.bucketEndTime(), known, policy.periodsPerYear(), slots);
            var work = new VolatilityCutWork.Intent(plan.epoch(), request, inputs, disputes);
            send("volatility-work-v1", work.key(), work, known.toEpochMilli());
        }
    }

    private final class CutCapture extends ContextualProcessor<String, byte[], String, byte[]> {
        @Override
        public void process(Record<String, byte[]> record) {
            ChainCut cut;
            try {
                if (record.value() == null || record.value().length > 128 * 1024) {
                    lifecycle(null, "REJECTED", "COMMAND_SIZE", record.timestamp());
                    return;
                }
                cut = read(record.value(), ChainCut.class);
            } catch (IllegalStateException | IllegalArgumentException invalid) {
                lifecycle(null, "REJECTED", "COMMAND_ENCODING", record.timestamp());
                return;
            }
            var shard = shardsByRoute.get(record.key());
            var now = clock.instant();
            var partition = context().recordMetadata().orElseThrow().partition();
            boolean certified = cutTopics.certified().equals(context().recordMetadata().orElseThrow().topic());
            if (certified != (cut.prefix() != null) || !certified && (cut.revisionAuthority() != null || record.value().length > 4096)) {
                lifecycle(cut, "REJECTED", "UNTRUSTED_PREFIX", record.timestamp());
                return;
            }
            boolean dispatch = cut.scope().equals(record.key());
            boolean expired = now.isAfter(cut.deadline());
            if ((!dispatch && (shard == null || plan.placements().get(shard) != partition
                    || !cut.underlying().equals(shard.underlyingId()))) || !cut.epoch().equals(plan.epoch())
                    || !cut.generation().equals(references.generation()) || expired && !(dispatch && cut.revisionAuthority() != null)
                    || now.isBefore(cut.knowledgeCut())) {
                lifecycle(cut, now.isAfter(cut.deadline()) ? "EXPIRED" : "REJECTED", "COMMAND_SCOPE_OR_TIME", record.timestamp());
                return;
            }
            if (dispatch && cut.revisionAuthority() != null
                    && (expired || cut.revisionAuthority().action() == ChainCut.RevisionAction.WITHDRAW)) {
                forwardWithdrawal(cut, record.timestamp());
                return;
            }
            var options = references.cohort(cut, Product.OPTION);
            if (options.isEmpty() || options.size() > 256
                    || options.stream().map(Binding::canonicalId).distinct().count() != options.size()) {
                if (dispatch && cut.revisionAuthority() != null) {
                    forwardWithdrawal(cut, record.timestamp());
                    return;
                }
                lifecycle(cut, "REJECTED", "COHORT_UNAVAILABLE", record.timestamp());
                return;
            }
            var byRoute = options.stream().collect(Collectors.groupingBy(binding -> plan.route(plan.optionShard(binding))));
            int expectedCalls = (int) options.stream().filter(binding -> binding.side() == Side.CE).count();
            if (byRoute.size() > 64 || byRoute.values().stream().anyMatch(values -> values.size() > 32)) {
                if (dispatch && cut.revisionAuthority() != null) {
                    forwardWithdrawal(cut, record.timestamp());
                    return;
                }
                lifecycle(cut, "REJECTED", "COHORT_SIZE", record.timestamp());
                return;
            }
            if (dispatch) {
                var registration = new ChainCut.Capture(cut, null, byRoute.keySet().stream().sorted().toList(),
                        options.stream().map(Binding::canonicalId).toList(), List.of(), null, List.of(), List.of(), 0, expectedCalls);
                context().forward(new Record<>(cut.scope(), encode(registration), record.timestamp()), "cut-work-v1");
                for (String route : byRoute.keySet().stream().sorted().toList()) {
                    context().forward(new Record<>(route, record.value(), record.timestamp()),
                            certified ? "certified-cut-fanout-v1" : "cut-fanout-v1");
                }
                lifecycle(cut, "DISPATCHED", "CAPTURE_REQUESTED", record.timestamp());
                return;
            }
            var local = byRoute.get(record.key());
            var spot = references.cohort(cut, Product.SPOT);
            var futures = references.cohort(cut, Product.FUTURE);
            if (local == null || spot.size() != 1 || futures.size() > 8
                    || futures.stream().map(Binding::canonicalId).distinct().count() != futures.size()) {
                lifecycle(cut, "REJECTED", "CONTEXT_REFERENCE_UNAVAILABLE", record.timestamp());
                return;
            }
            KeyValueStore<String, byte[]> quotes = context().getStateStore(TIMELINES);
            KeyValueStore<String, Long> progress = context().getStateStore(PROGRESS);
            var selected = new java.util.ArrayList<CanonicalObservation>();
            var baselines = new java.util.ArrayList<CanonicalObservation>();
            for (Binding binding : local) {
                var selection = ShardQuoteStore.select(quotes, record.key() + "/" + binding.canonicalId(), json, binding,
                        cut.marketCut(), cut.knowledgeCut(), Duration.ofSeconds(5), Duration.ofMinutes(5));
                var current = selection.current();
                if (current == null) continue;
                selected.add(current);
                var prior = selection.previous();
                if (prior != null && references.sameSession(binding, prior.clocks().marketAt(),
                        current.clocks().marketAt(), cut.knowledgeCut())) {
                    baselines.add(prior);
                }
            }
            var contextSpot = select(cut, record.key(), spot.getFirst(), quotes);
            var contextFutures = futures.stream().map(binding -> select(cut, record.key(), binding, quotes))
                    .filter(java.util.Objects::nonNull).toList();
            var prefix = progress.get("shard-input");
            if (certified && !cut.prefix().shardApplied(topics.shards(), partition, prefix == null ? 0 : prefix)) {
                lifecycle(cut, "UNAVAILABLE", "SHARD_FENCE_NOT_APPLIED", record.timestamp());
                return;
            }
            var capture = new ChainCut.Capture(cut, record.key(), byRoute.keySet().stream().sorted().toList(),
                    options.stream().map(Binding::canonicalId).toList(), selected, contextSpot, contextFutures, baselines,
                    prefix == null ? 0 : prefix, expectedCalls);
            context().forward(new Record<>(cut.scope(), encode(capture), record.timestamp()), "cut-work-v1");
        }

        private void forwardWithdrawal(ChainCut cut, long timestamp) {
            var work = new ChainCut.Capture(cut, null, List.of(), List.of(), List.of(), null, List.of(), List.of(), 0, 0);
            context().forward(new Record<>(cut.scope(), encode(work), timestamp), "cut-work-v1");
        }

        private CanonicalObservation select(ChainCut cut, String route, Binding binding, KeyValueStore<String, byte[]> quotes) {
            return ShardQuoteStore.select(quotes, route + "/" + binding.canonicalId(), json, binding, cut.marketCut(),
                    cut.knowledgeCut(), Duration.ofSeconds(5), Duration.ZERO).current();
        }

        private void lifecycle(ChainCut cut, String disposition, String reason, long timestamp) {
            var meta = context().recordMetadata().orElseThrow();
            var position = new Coordinate(meta.topic(), meta.partition(), meta.offset());
            String id = cut == null ? CutIdentity.id("malformed-cut", position).toString() : cut.id().toString();
            var status = new CutLifecycle(id, "capture", disposition, reason, position);
            context().forward(new Record<>(id, encode(status), timestamp), "cut-capture-lifecycle-v1");
            metrics.counter("qfae.shadow.cut.capture.lifecycle", "disposition", disposition).increment();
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
