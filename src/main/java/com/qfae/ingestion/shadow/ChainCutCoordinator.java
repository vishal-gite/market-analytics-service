package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

/** Bounded control-plane aggregation. Task ownership fences capture consumption and publication. */
final class ChainCutCoordinator {
    static final String PENDING = "pending-cuts-v1";
    static final String FINISHED = "finished-cuts-v1";
    static final String PRIOR = "prior-chain-valuation-v1";
    static final String REVISIONS = "live-chain-revision-heads-v2";
    private static final int MAX_ACTIVE = 16;
    private final ChainCutAnalytics analytics;

    ChainCutCoordinator(AlignedOptionValuation valuation) {
        analytics = new ChainCutAnalytics(valuation);
    }

    record Pending(ChainCut cut, List<String> expected, List<UUID> contracts,
                   TreeMap<String, ChainCut.Capture> captures, boolean conflict, int expectedCalls) {}
    record RevisionHead(UUID eventId, boolean eligible, boolean fenced, int observed, int usable) {
        boolean improves(RevisionHead previous) {
            return (!previous.eligible() || eligible) && (!previous.fenced() || fenced)
                    && observed >= previous.observed() && usable >= previous.usable()
                    && (eligible != previous.eligible() || fenced != previous.fenced()
                        || observed > previous.observed() || usable > previous.usable());
        }
    }

    ContextualProcessor<String, byte[], String, byte[]> worker(ObjectMapper json, Clock clock, MeterRegistry metrics,
                                                               String outputTopic, String contractTopic) {
        return new ContextualProcessor<>() {
            private KeyValueStore<String, byte[]> pending;
            private WindowStore<String, byte[]> finished;
            private KeyValueStore<String, byte[]> prior;
            private WindowStore<String, byte[]> revisions;

            @Override
            public void init(ProcessorContext<String, byte[]> context) {
                super.init(context);
                pending = context.getStateStore(PENDING);
                finished = context.getStateStore(FINISHED);
                prior = context.getStateStore(PRIOR);
                revisions = context.getStateStore(REVISIONS);
                context.schedule(Duration.ofSeconds(1), PunctuationType.WALL_CLOCK_TIME, this::expire);
            }

            @Override
            public void process(Record<String, byte[]> record) {
                if (record.value() == null || record.value().length > 256 * 1024) {
                    lifecycle(null, "REJECTED", "CAPTURE_SIZE", record.timestamp());
                    return;
                }
                ChainCut.Capture part;
                try {
                    part = json.readValue(record.value(), ChainCut.Capture.class);
                } catch (IOException | IllegalArgumentException invalid) {
                    lifecycle(null, "REJECTED", "CAPTURE_ENCODING", record.timestamp());
                    return;
                }
                var cut = part.cut();
                if (cut == null || !cut.scope().equals(record.key()) || !valid(part)) {
                    lifecycle(cut, "REJECTED", "CAPTURE_SCOPE", record.timestamp());
                    return;
                }
                String key = cut.id().toString();
                long window = cut.knowledgeCut().toEpochMilli();
                if (finished.fetch(key, window) != null) return;
                byte[] stored = pending.get(key);
                if (stored == null && clock.instant().isAfter(cut.deadline())) {
                    lifecycle(cut, "EXPIRED", "WORK_DEADLINE", record.timestamp());
                    finished.put(key, new byte[]{1}, window);
                    return;
                }
                if (stored == null && atCapacity()) {
                    lifecycle(cut, "REJECTED", "WORK_CAPACITY", record.timestamp());
                    finished.put(key, new byte[]{1}, window);
                    return;
                }
                var previous = stored == null ? new Pending(cut, part.requiredRoutes(),
                        part.expectedContracts(), new TreeMap<>(), false, part.expectedCalls()) : decode(stored, Pending.class);
                var captures = previous.captures();
                boolean conflict = previous.conflict() || !previous.cut().withPrefix(null).equals(cut.withPrefix(null))
                        || !previous.expected().equals(part.requiredRoutes()) || !previous.contracts().equals(part.expectedContracts())
                        || previous.expectedCalls() != part.expectedCalls();
                if (!conflict && previous.cut().prefix() != null && (cut.prefix() == null
                        || !cut.prefix().encompasses(previous.cut().prefix()))) {
                    lifecycle(cut, "UNAVAILABLE", "CAPTURE_BEHIND_REGISTERED_FENCE", record.timestamp());
                    return;
                }
                if (!conflict && part.route() != null && !clock.instant().isAfter(cut.deadline())) {
                    var existing = captures.putIfAbsent(part.route(), part);
                    if (existing != null) {
                        conflict = !sameObservationCapture(existing, part);
                        if (!conflict && part.observedShardPrefix() > existing.observedShardPrefix()) {
                            captures.put(part.route(), part);
                        } else if (!conflict) {
                            return;
                        }
                    }
                } else if (!conflict && part.route() == null && stored != null && !clock.instant().isAfter(cut.deadline())) {
                    return;
                }
                var next = new Pending(previous.cut(), previous.expected(), previous.contracts(), captures, conflict, previous.expectedCalls());
                if (conflict || captures.size() == next.expected().size() || clock.instant().isAfter(cut.deadline())) {
                    publish(key, next, clock.millis());
                } else {
                    pending.put(key, encode(next));
                    if (stored == null) lifecycle(cut, "ACCEPTED", "WAITING_FOR_SHARDS", record.timestamp());
                }
            }

            private void lifecycle(ChainCut cut, String disposition, String reason, long now) {
                var position = context().recordMetadata().map(meta ->
                        new ShadowTopology.Coordinate(meta.topic(), meta.partition(), meta.offset())).orElse(null);
                String id = cut == null ? CutIdentity.id("malformed-capture", position).toString() : cut.id().toString();
                context().forward(new Record<>(id, encode(new ShadowTopology.CutLifecycle(
                        id, "work", disposition, reason, position)), now), "cut-worker-lifecycle-v1");
                metrics.counter("qfae.shadow.cut.work.lifecycle", "disposition", disposition).increment();
            }

            private boolean atCapacity() {
                try (var entries = pending.all()) {
                    int count = 0;
                    while (entries.hasNext() && count < MAX_ACTIVE) {
                        entries.next();
                        count++;
                    }
                    return count == MAX_ACTIVE;
                }
            }

            private void expire(long now) {
                var expired = new ArrayList<Pending>();
                try (var entries = pending.all()) {
                    while (entries.hasNext()) {
                        var active = decode(entries.next().value, Pending.class);
                        if (clock.instant().isAfter(active.cut().deadline())) expired.add(active);
                    }
                }
                for (Pending active : expired) publish(active.cut().id().toString(), active, now);
            }

            private void publish(String key, Pending active, long now) {
                String disposition;
                try {
                    String scope = active.cut().scope();
                    var earlier = prior.get(scope);
                    var starting = io.micrometer.core.instrument.Timer.start(metrics);
                    ChainCutAnalytics.Calculation calculation;
                    try {
                        calculation = analytics.calculate(active, clock.instant(), earlier == null ? null
                                : decode(earlier, ChainCutAnalytics.Prior.class), outputTopic);
                    } finally {
                        starting.stop(metrics.timer("qfae.shadow.cut.calculate"));
                    }
                    var event = calculation.event();
                    String revisionKey = event.logicalKey() + "/" + event.calculationConfigHash();
                    long revisionTime = event.knowledgeCut().toEpochMilli();
                    var existing = revisions.fetch(revisionKey, revisionTime);
                    var last = existing == null ? null : decode(existing, RevisionHead.class);
                    var coverage = event.payload() == null ? null : event.payload().coverage();
                    var next = new RevisionHead(event.eventId(), event.eligibleForPointInTime(),
                            coverage != null && coverage.sourcePrefixVerified(),
                            coverage == null ? 0 : coverage.observed(), coverage == null ? 0 : coverage.eligible());
                    if (last == null || !next.eventId().equals(last.eventId()) && next.improves(last)) {
                        var bytes = encode(last == null ? event : event.superseding(last.eventId()));
                        if (bytes.length > 512 * 1024) throw new IllegalArgumentException("Chain output exceeds byte budget");
                        context().forward(new Record<>(scope, bytes, now), "chain-shadow-v2");
                        if (event.payload() != null) {
                            for (var leg : event.payload().legs()) {
                                var contract = ContractCutObservation.from(event, active.cut().carry(), leg, contractTopic);
                                context().forward(new Record<>(leg.contract().toString(), encode(contract), now), "contract-shadow-v2");
                            }
                        }
                        revisions.put(revisionKey, encode(next), revisionTime);
                        disposition = event.payload() == null ? "UNAVAILABLE" : event.completeness();
                        if (calculation.next() != null) prior.put(scope, encode(calculation.next()));
                    } else {
                        disposition = next.eventId().equals(last.eventId()) ? "DUPLICATE" : "RETAINED_EXISTING_REVISION";
                    }
                } catch (IllegalArgumentException | ArithmeticException invalid) {
                    context().forward(new Record<>(active.cut().scope(),
                            encode(analytics.unavailable(active, clock.instant(), outputTopic)), now), "chain-shadow-v2");
                    disposition = "UNAVAILABLE";
                }
                lifecycle(active.cut(), disposition, active.conflict() ? "CONFLICTING_CAPTURE"
                        : active.captures().size() < active.expected().size() ? "CAPTURE_DEADLINE" : "EVALUATED", now);
                pending.delete(key);
                finished.put(key, key.getBytes(StandardCharsets.US_ASCII), active.cut().knowledgeCut().toEpochMilli());
                metrics.counter("qfae.shadow.cut.work.finished").increment();
            }

            private byte[] encode(Object value) {
                try {
                    return json.writeValueAsBytes(value);
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot serialize cut", e);
                }
            }

            private <T> T decode(byte[] bytes, Class<T> type) {
                try {
                    return json.readValue(bytes, type);
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot decode private cut state", e);
                }
            }
        };
    }

    private static boolean valid(ChainCut.Capture part) {
        return !part.requiredRoutes().isEmpty() && part.requiredRoutes().size() <= 64
                && (part.route() == null ? part.options().isEmpty() && part.futures().isEmpty()
                        && part.baselines().isEmpty() && part.spot() == null : part.requiredRoutes().contains(part.route()))
                && part.observedShardPrefix() >= 0 && part.expectedContracts().size() <= 256
                && part.expectedCalls() >= 0 && part.expectedCalls() <= part.expectedContracts().size()
                && part.options().size() <= 32 && part.baselines().size() <= 32 && part.futures().size() <= 8
                && part.options().stream().allMatch(o -> applicableOption(part, o))
                && part.baselines().stream().allMatch(o -> applicableOption(part, o));
    }

    private static boolean applicableOption(ChainCut.Capture part, CanonicalObservation observation) {
        var cut = part.cut();
        var binding = observation.instrument();
        return binding.product() == CanonicalObservation.Product.OPTION && observation.quality().eligible()
                && binding.underlyingId().equals(cut.underlying()) && binding.exchange().equals(cut.exchange())
                && binding.segment().equals(cut.segment()) && cut.expiry().equals(observation.quality().effectiveExpiry())
                && cut.generation().equals(observation.quality().referenceGeneration())
                && !observation.clocks().marketAt().isAfter(cut.marketCut())
                && !observation.clocks().knownAt().isAfter(cut.knowledgeCut())
                && part.expectedContracts().contains(binding.canonicalId());
    }

    static boolean sameObservationCapture(ChainCut.Capture a, ChainCut.Capture b) {
        return a.options().equals(b.options()) && a.futures().equals(b.futures()) && a.baselines().equals(b.baselines())
                && java.util.Objects.equals(a.spot(), b.spot());
    }
}
