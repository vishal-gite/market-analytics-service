package com.marketanalytics.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.volatility.realized.PointInTimeVolatility;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.WindowStore;

/** Existing volatility kernels run outside shard admission on immutable selected candle inputs. */
final class VolatilityCutWork extends ContextualProcessor<String, byte[], String, byte[]> {
    static final String REVISIONS = "live-volatility-revisions-v1";
    record Policy(UUID instrument, String timeFrame, int bars, double periodsPerYear) {
        Policy {
            if (instrument == null || timeFrame == null || "ONE_DAY".equals(timeFrame)
                    || CanonicalObservation.Candle.nominalSeconds(timeFrame) == 0 || bars < 3 || bars > 32
                    || !Double.isFinite(periodsPerYear) || periodsPerYear <= 0) {
                throw new IllegalArgumentException("Invalid live intraday volatility policy");
            }
        }
    }
    record Intent(String epoch, PointInTimeVolatility.Request request, List<CanonicalObservation> candles) {
        Intent { candles = List.copyOf(candles); }
        String key() { return request.instrument() + "/" + request.provider() + "/" + request.windowId() + "/" + request.marketCut(); }
    }
    record Head(Instant knownAt, UUID eventId, UUID revisionId) {}
    record Envelope(int schemaVersion, String eventType, String authority, String logicalKey, UUID eventId,
                    UUID revisionId, UUID supersedesEventId, Instant cutoffAt, Instant knowledgeCut,
                    Instant calculatedAt, Instant durablyAvailableAt, boolean eligibleForPointInTime,
                    String referenceSnapshotId, String formulaVersion, String calculationConfigHash,
                    String topologyEpoch, List<ChainCutAnalytics.Input> inputs, PointInTimeVolatility.Result payload,
                    PointInTimeVolatility.Coverage coverage) {}

    private final ObjectMapper json;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final PointInTimeVolatility calculation = new PointInTimeVolatility();
    private WindowStore<String, byte[]> revisions;

    VolatilityCutWork(ObjectMapper json, Clock clock, MeterRegistry metrics) {
        this.json = json;
        this.clock = clock;
        this.metrics = metrics;
    }

    @Override
    public void init(ProcessorContext<String, byte[]> context) {
        super.init(context);
        revisions = context.getStateStore(REVISIONS);
    }

    @Override
    public void process(Record<String, byte[]> record) {
        metrics.timer("analytics.shadow.volatility.work").record(() -> apply(record));
    }

    private void apply(Record<String, byte[]> record) {
        Intent work;
        try {
            work = record.value() == null || record.value().length > 192 * 1024 ? null
                    : json.readValue(record.value(), Intent.class);
        } catch (IOException | IllegalArgumentException invalid) {
            work = null;
        }
        if (work == null || work.request() == null || !work.key().equals(record.key())
                || work.request().expected().size() > 32 || work.candles().size() > 32) {
            var source = context().recordMetadata().orElseThrow();
            var position = new ShadowTopology.Coordinate(source.topic(), source.partition(), source.offset());
            String id = CutIdentity.id("rejected-volatility-work", position).toString();
            context().forward(new Record<>(id, encode(new ShadowTopology.CutLifecycle(id, "volatility", "REJECTED",
                    "INVALID_WORK", position)), record.timestamp()), "volatility-lifecycle-v1");
            return;
        }
        var request = work.request();
        long window = request.marketCut().toEpochMilli();
        var existing = revisions.fetch(record.key(), window);
        var past = existing == null ? null : read(existing);
        if (past != null && past.knownAt().isAfter(request.knowledgeCut())) return;
        var result = calculation.calculate(request, work.candles());
        var inputs = work.candles().stream().map(ChainCutAnalytics.Input::of).toList();
        String config = CutIdentity.hash("nominal-intraday-v1", request.windowId(), request.periodsPerYear());
        UUID revision = CutIdentity.id("realized-revision-v1", config, result, inputs);
        if (past != null && past.revisionId().equals(revision)) return;
        UUID event = CutIdentity.id("realized-shadow-v1", work.epoch(), revision);
        var envelope = new Envelope(2, "REALIZED_VOLATILITY", "SHADOW", record.key(), event, revision,
                past == null ? null : past.eventId(), request.marketCut(), request.knowledgeCut(), clock.instant(),
                null, false, request.referenceGeneration(), result.formulaVersion(), config, work.epoch(), inputs,
                result, result.coverage());
        context().forward(new Record<>(record.key(), encode(envelope), record.timestamp()), "volatility-shadow-v2");
        revisions.put(record.key(), encode(new Head(request.knowledgeCut(), event, revision)), window);
    }

    private Head read(byte[] data) {
        try {
            return json.readValue(data, Head.class);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot restore volatility revision", failure);
        }
    }

    private byte[] encode(Object value) {
        try {
            return json.writeValueAsBytes(value);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot serialize volatility work", failure);
        }
    }

    static Duration revisionRetention() { return Duration.ofDays(7); }
}
