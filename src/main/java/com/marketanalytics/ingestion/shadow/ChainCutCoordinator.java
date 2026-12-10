package com.marketanalytics.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.pricing.service.AlignedOptionValuation;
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
    private static final int MAX_ACTIVE = 16;
    private final ChainCutAnalytics analytics;

    ChainCutCoordinator(AlignedOptionValuation valuation) {
        analytics = new ChainCutAnalytics(valuation);
    }

    record Pending(ChainCut cut, List<String> expected, List<UUID> contracts,
                   TreeMap<String, ChainCut.Capture> captures, boolean conflict) {}

    ContextualProcessor<String, byte[], String, byte[]> worker(ObjectMapper json, Clock clock, MeterRegistry metrics) {
        return new ContextualProcessor<>() {
            private KeyValueStore<String, byte[]> pending;
            private WindowStore<String, byte[]> finished;
            private KeyValueStore<String, byte[]> prior;

            @Override
            public void init(ProcessorContext<String, byte[]> context) {
                super.init(context);
                pending = context.getStateStore(PENDING);
                finished = context.getStateStore(FINISHED);
                prior = context.getStateStore(PRIOR);
                context.schedule(Duration.ofSeconds(1), PunctuationType.WALL_CLOCK_TIME, this::expire);
            }

            @Override
            public void process(Record<String, byte[]> record) {
                if (record.value() == null || record.value().length > 256 * 1024) {
                    metrics.counter("analytics.shadow.cut.work.rejected").increment();
                    return;
                }
                var part = decode(record.value(), ChainCut.Capture.class);
                var cut = part.cut();
                String key = cut.id().toString();
                if (!cut.scope().equals(record.key()) || !valid(part)) {
                    throw new IllegalStateException("Invalid private cut capture");
                }
                long window = cut.knowledgeCut().toEpochMilli();
                if (finished.fetch(key, window) != null) return;
                byte[] stored = pending.get(key);
                if (stored == null && clock.instant().isAfter(cut.deadline())) {
                    metrics.counter("analytics.shadow.cut.work.expired").increment();
                    return;
                }
                if (stored == null && atCapacity()) {
                    metrics.counter("analytics.shadow.cut.work.capacity").increment();
                    return;
                }
                var previous = stored == null ? new Pending(cut, part.requiredRoutes(),
                        part.expectedContracts(), new TreeMap<>(), false) : decode(stored, Pending.class);
                var captures = previous.captures();
                boolean conflict = previous.conflict() || !previous.cut().equals(cut)
                        || !previous.expected().equals(part.requiredRoutes()) || !previous.contracts().equals(part.expectedContracts());
                if (!conflict && !clock.instant().isAfter(cut.deadline())) {
                    var existing = captures.putIfAbsent(part.route(), part);
                    conflict = existing != null && !sameCapture(existing, part);
                }
                var next = new Pending(cut, previous.expected(), previous.contracts(), captures, conflict);
                if (conflict || captures.size() == next.expected().size() || clock.instant().isAfter(cut.deadline())) {
                    publish(key, next, clock.millis());
                } else {
                    pending.put(key, encode(next));
                }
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
                try {
                    String scope = active.cut().scope();
                    var earlier = prior.get(scope);
                    var calculation = analytics.calculate(active, clock.instant(), earlier == null ? null
                            : decode(earlier, ChainCutAnalytics.Prior.class));
                    var event = calculation.event();
                    var bytes = encode(event);
                    if (bytes.length > 512 * 1024) throw new IllegalArgumentException("Chain output exceeds byte budget");
                    context().forward(new Record<>(scope, bytes, now), "chain-shadow-v2");
                    if (calculation.next() != null) prior.put(scope, encode(calculation.next()));
                } catch (IllegalArgumentException | ArithmeticException invalid) {
                    context().forward(new Record<>(active.cut().scope(),
                            encode(ChainCutAnalytics.unavailable(active, clock.instant())), now), "chain-shadow-v2");
                }
                pending.delete(key);
                finished.put(key, key.getBytes(StandardCharsets.US_ASCII), active.cut().knowledgeCut().toEpochMilli());
                metrics.counter("analytics.shadow.cut.work.finished").increment();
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
                && part.requiredRoutes().contains(part.route()) && part.expectedContracts().size() <= 256
                && part.options().size() <= 32 && part.baselines().size() <= 32 && part.futures().size() <= 8;
    }

    private static boolean sameCapture(ChainCut.Capture a, ChainCut.Capture b) {
        return a.options().equals(b.options()) && a.futures().equals(b.futures()) && a.baselines().equals(b.baselines())
                && java.util.Objects.equals(a.spot(), b.spot());
    }
}
