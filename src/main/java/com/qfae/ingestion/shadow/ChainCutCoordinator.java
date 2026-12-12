package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.service.AlignedOptionValuation;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
    static final String REFERENCE_REVISION_HEADER = "qfae-reference-revision-v1";
    private static final int MAX_ACTIVE = 16;
    private static final int MAX_RETAINED_REPLACEMENTS = 32;
    private static final int MAX_REPLAY_BYTES = 256 * 1024;
    private final ChainCutAnalytics analytics;
    private final LiveIvHistory.Policy historyPolicy;

    ChainCutCoordinator(AlignedOptionValuation valuation) {
        this(valuation, LiveIvHistory.DEFAULT);
    }

    ChainCutCoordinator(AlignedOptionValuation valuation, LiveIvHistory.Policy historyPolicy) {
        analytics = new ChainCutAnalytics(valuation, historyPolicy);
        this.historyPolicy = historyPolicy;
    }

    record Pending(ChainCut cut, List<String> expected, List<UUID> contracts,
                   TreeMap<String, ChainCut.Capture> captures, boolean conflict, int expectedCalls,
                   CausalPrefix retainedPrefix) {
        Pending(ChainCut cut, List<String> expected, List<UUID> contracts, TreeMap<String, ChainCut.Capture> captures,
                boolean conflict, int expectedCalls) {
            this(cut, expected, contracts, captures, conflict, expectedCalls, null);
        }
    }

    record ReferenceRevision(String epoch, String previousRateReference, String previousHistoryReference,
                             Instant knownAt, ChainCut.Carry replacement, List<String> equivalentRateReferences,
                             List<UUID> historicalContracts) {
        ReferenceRevision(String epoch, String previousRateReference, String previousHistoryReference,
                          Instant knownAt, ChainCut.Carry replacement) {
            this(epoch, previousRateReference, previousHistoryReference, knownAt, replacement, List.of(), List.of());
        }

        ReferenceRevision(String epoch, String previousRateReference, String previousHistoryReference,
                          Instant knownAt, ChainCut.Carry replacement, List<String> equivalentRateReferences) {
            this(epoch, previousRateReference, previousHistoryReference, knownAt, replacement, equivalentRateReferences, List.of());
        }

        ReferenceRevision {
            equivalentRateReferences = equivalentRateReferences == null ? List.of() : List.copyOf(equivalentRateReferences);
            historicalContracts = historicalContracts == null ? List.of() : List.copyOf(historicalContracts);
            if (epoch == null || previousRateReference == null || !previousRateReference.matches("mbdc:[a-f0-9]{64}")
                    || previousHistoryReference == null || !previousHistoryReference.matches("mbdc:[a-f0-9]{64}")
                    || equivalentRateReferences.size() > MAX_RETAINED_REPLACEMENTS || equivalentRateReferences.stream()
                            .anyMatch(value -> !value.matches("mbdc:[a-f0-9]{64}"))
                    || knownAt == null || historicalContracts.size() > 128 || replacement != null && (!knownAt.equals(replacement.knownAt())
                        || !replacement.rateRef().matches("mbdc:[a-f0-9]{64}")
                        || previousRateReference.equals(replacement.rateRef())
                        || !(historicalContracts.isEmpty() ? replacement.rateRef() : previousHistoryReference)
                            .equals(replacement.ivHistoryReference()))) {
                throw new IllegalArgumentException("Invalid managed reference correction");
            }
        }

        boolean affects(String rateReference) {
            return previousRateReference.equals(rateReference) || equivalentRateReferences.contains(rateReference);
        }
    }

    record Replay(Pending input, ChainCutAnalytics.Prior baseline, UUID eventId, String policy, List<UUID> ivDependencies) {
        Replay {
            ivDependencies = ivDependencies == null ? List.of() : List.copyOf(ivDependencies);
        }
    }
    record RevisionHead(UUID eventId, Map<UUID, UUID> contractEvents, boolean eligible, boolean fenced, int observed, int usable,
                        Instant knowledgeCut, String authorityEvidence, UUID authorityRequest, String historyReference) {
        RevisionHead(UUID eventId, Map<UUID, UUID> contractEvents, boolean eligible, boolean fenced, int observed, int usable) {
            this(eventId, contractEvents, eligible, fenced, observed, usable, null, null, null, null);
        }

        boolean authoritative() { return authorityEvidence != null; }

        boolean authorizes(ChainCut.RevisionAuthority authority) {
            return eventId.equals(authority.predecessorEvent()) && knowledgeCut != null
                    && !authority.knownAt().isBefore(knowledgeCut) && !authority.evidenceId().equals(authorityEvidence);
        }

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
            private KeyValueStore<String, byte[]> ivHistory;
            private String historySweepCursor;

            @Override
            public void init(ProcessorContext<String, byte[]> context) {
                super.init(context);
                pending = context.getStateStore(PENDING);
                finished = context.getStateStore(FINISHED);
                prior = context.getStateStore(PRIOR);
                revisions = context.getStateStore(REVISIONS);
                ivHistory = context.getStateStore(LiveIvHistory.STORE);
                context.schedule(Duration.ofSeconds(1), PunctuationType.WALL_CLOCK_TIME, this::expire);
                context.schedule(Duration.ofSeconds(30), PunctuationType.WALL_CLOCK_TIME, this::sweepIvHistory);
            }

            @Override
            public void process(Record<String, byte[]> record) {
                if (record.value() == null || record.value().length > 256 * 1024) {
                    lifecycle(null, "REJECTED", "CAPTURE_SIZE", record.timestamp());
                    return;
                }
                if (record.headers().lastHeader(REFERENCE_REVISION_HEADER) != null) {
                    try {
                        reconcileReference(record.key(), json.readValue(record.value(), ReferenceRevision.class));
                    } catch (IOException invalid) {
                        lifecycle(null, "REJECTED", "REFERENCE_REVISION_ENCODING", record.timestamp());
                    }
                    return;
                }
                ChainCut.Capture part;
                try {
                    part = json.readValue(record.value(), ChainCut.Capture.class);
                } catch (IOException | IllegalArgumentException invalid) {
                    lifecycle(null, "REJECTED", "CAPTURE_ENCODING", record.timestamp());
                    return;
                }
                var cut = part == null ? null : part.cut();
                if (cut == null || !cut.scope().equals(record.key()) || !valid(part)) {
                    lifecycle(cut, "REJECTED", "CAPTURE_SCOPE", record.timestamp());
                    return;
                }
                String key = cut.id().toString();
                long window = cut.knowledgeCut().toEpochMilli();
                if (finished.fetch(key, window) != null) return;
                byte[] stored = pending.get(key);
                if (cut.revisionAuthority() != null && (part.requiredRoutes().isEmpty()
                        || (stored == null && (clock.instant().isAfter(cut.deadline()) || atCapacity())))) {
                    publish(key, new Pending(cut, List.of(), part.expectedContracts(), new TreeMap<>(), false,
                            part.expectedCalls()), clock.millis());
                    return;
                }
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
                boolean conflict = previous.conflict()
                        || !previous.cut().withPrefix(null).equals(cut.withPrefix(null))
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

            private void sweepIvHistory(long now) {
                var expired = new ArrayList<String>();
                Instant cutoff = clock.instant();
                try (var rows = ivHistory.range(historySweepCursor, null)) {
                    for (int count = 0; count < 128 && rows.hasNext(); count++) {
                        var row = rows.next();
                        if (row.key.equals(historySweepCursor)) continue;
                        historySweepCursor = row.key;
                        if (LiveIvHistory.retired(decode(row.value, LiveIvHistory.State.class), historyPolicy, cutoff)) {
                            expired.add(row.key);
                        }
                    }
                    if (!rows.hasNext()) historySweepCursor = null;
                }
                for (String key : expired) ivHistory.delete(key);
                metrics.counter("qfae.shadow.iv-history.retired").increment(expired.size());
            }

            private void publish(String key, Pending active, long now) {
                var stored = prior.get(active.cut().scope());
                var liveBaseline = stored == null ? null : decode(stored, ChainCutAnalytics.Prior.class);
                var baseline = liveBaseline;
                if (baseline != null && baseline.carry() != null
                        && !historyReference(baseline.carry()).equals(historyReference(active.cut().carry()))) baseline = null;
                var cut = active.cut();
                var claim = cut.revisionAuthority();
                if (claim != null && claim.dependenciesOnly() != null) {
                    complete(key, active, now, "REJECTED", "INTERNAL_DEPENDENCY_AUTHORITY");
                    return;
                }
                if (claim != null) {
                    var original = revisions.fetch("replay/" + cut.scope(), cut.marketCut().toEpochMilli());
                    if (original != null) {
                        var replay = decode(original, Replay.class);
                        if (replay.eventId().equals(claim.predecessorEvent())) baseline = replay.baseline();
                    }
                }
                var next = publish(key, active, now, baseline, liveBaseline, false);
                if (claim != null) {
                    var accepted = revisions.fetch(authorityKey(cut, analytics.policyId()), cut.marketCut().toEpochMilli());
                    if (accepted != null && cut.id().equals(decode(accepted, RevisionHead.class).authorityRequest())) {
                        repairDependents(cut, claim.predecessorEvent(), next, now);
                    }
                }
            }

            private ChainCutAnalytics.Prior publish(String key, Pending active, long now,
                    ChainCutAnalytics.Prior baseline, ChainCutAnalytics.Prior liveBaseline, boolean retainedReplay) {
                var cut = active.cut();
                String scope = cut.scope();
                ChainCutAnalytics.Calculation calculation;
                try {
                    var starting = io.micrometer.core.instrument.Timer.start(metrics);
                    try {
                        calculation = analytics.calculate(active, clock.instant(), baseline, outputTopic);
                    } finally {
                        starting.stop(metrics.timer("qfae.shadow.cut.calculate"));
                    }
                } catch (IllegalArgumentException | ArithmeticException invalid) {
                    calculation = new ChainCutAnalytics.Calculation(analytics.unavailable(active, clock.instant(), outputTopic), null);
                }

                var event = calculation.event();
                String revisionKey = event.logicalKey() + "/" + event.calculationConfigHash();
                long revisionTime = event.knowledgeCut().toEpochMilli();
                String authorityKey = authorityKey(cut, event.calculationConfigHash());
                long marketTime = cut.marketCut().toEpochMilli();
                byte[] authorityBytes = revisions.fetch(authorityKey, marketTime);
                var authorityHead = authorityBytes == null ? null : decode(authorityBytes, RevisionHead.class);
                var claim = cut.revisionAuthority();
                if (claim != null && (authorityHead == null || !authorityHead.authorizes(claim))) {
                    if (authorityHead != null && claim.evidenceId().equals(authorityHead.authorityEvidence())
                            && authorityHead.authorityRequest() != null && !cut.id().equals(authorityHead.authorityRequest())) {
                        withdrawConflict(key, active, authorityHead, liveBaseline, now);
                        return null;
                    }
                    complete(key, active, now, "REJECTED", "AUTHORITY_PREDECESSOR_UNVERIFIED");
                    return null;
                }
                if (claim == null && (authorityHead != null && authorityHead.authoritative()
                        || revokedReference(cut, now))) {
                    complete(key, active, now, "RETAINED_EXISTING_REVISION", "AUTHORITATIVE_HEAD");
                    return null;
                }
                byte[] existing = claim == null ? revisions.fetch(revisionKey, revisionTime) : authorityBytes;
                var last = existing == null ? null : decode(existing, RevisionHead.class);
                if (claim != null && (claim.action() == ChainCut.RevisionAction.WITHDRAW || event.payload() == null)) {
                    event = compactWithdrawal(active, last, now,
                            active.conflict() ? "CONFLICTING_AUTHORITY_OR_CAPTURE" : "REPLACEMENT_UNAVAILABLE", outputTopic);
                    calculation = new ChainCutAnalytics.Calculation(event, null);
                }
                if (claim == null && last != null && (event.eventId().equals(last.eventId()) || !revision(event, Map.of(), null).improves(last))) {
                    complete(key, active, now, event.eventId().equals(last.eventId()) ? "DUPLICATE" : "RETAINED_EXISTING_REVISION",
                            "EVALUATED");
                    return null;
                }

                var published = last == null ? event : event.superseding(last.eventId());
                if (claim != null && !retainedReplay && last.historyReference() != null) {
                    for (var contract : last.contractEvents().keySet()) {
                        var historyKey = historyKey(scope, contract, event.calculationConfigHash(), last.historyReference());
                        var stored = ivHistory.get(historyKey);
                        if (stored != null) {
                            var revised = LiveIvHistory.withoutChain(decode(stored, LiveIvHistory.State.class), last.eventId());
                            ivHistory.put(historyKey, encode(revised));
                        }
                    }
                }
                var comparisons = new java.util.HashMap<UUID, LiveIvHistory.Comparison>();
                var historyWrites = new java.util.LinkedHashMap<String, byte[]>();
                for (var sample : calculation.midSamples()) {
                    var contract = sample.cohort().contract();
                    String historyKey = historyKey(scope, contract, event.calculationConfigHash(), historyReference(cut.carry()));
                    byte[] stored = ivHistory.get(historyKey);
                    var update = LiveIvHistory.evaluate(historyPolicy, event.calculationConfigHash(),
                            stored == null ? null : decode(stored, LiveIvHistory.State.class), sample,
                            cut.carry().rateRef(), published.eventId(), retainedReplay || claim != null);
                    comparisons.put(contract, update.comparison());
                    if (update.state() != null) historyWrites.put(historyKey, encode(update.state()));
                }
                List<Publication> publications;
                try {
                    publications = prepare(scope, published, active.cut(), contractTopic, last, comparisons, this::encode);
                } catch (IllegalArgumentException | IllegalStateException invalid) {
                    if (claim == null) {
                        if (invalid instanceof IllegalStateException fatal) throw fatal;
                        complete(key, active, now, "REJECTED", "PUBLICATION_BUDGET_OR_MEMBERSHIP");
                        return null;
                    }
                    event = compactWithdrawal(active, last, now, "REPLACEMENT_OUTPUT_UNAVAILABLE", outputTopic);
                    published = event.superseding(last.eventId());
                    calculation = new ChainCutAnalytics.Calculation(event, null);
                    historyWrites.clear();
                    publications = prepare(scope, published, cut, contractTopic, last, Map.of(), this::encode);
                }
                var contractEvents = new java.util.HashMap<UUID, UUID>();
                var currentMembers = java.util.Set.copyOf(event.expectedContracts());
                for (var publication : publications) {
                    if (publication.contractEvent() != null) {
                        var member = UUID.fromString(publication.key());
                        if (currentMembers.contains(member)) contractEvents.put(member, publication.contractEvent());
                    }
                }
                byte[] revisionBytes = encode(revision(event, contractEvents, claim == null ? null : cut.id()));
                byte[] priorBytes = calculation.next() == null ? null : encode(calculation.next());
                var ivDependencies = comparisons.values().stream().flatMap(value -> value.inputChainEvents().stream())
                        .distinct().sorted().limit(4096).toList();
                byte[] replay = event.eligibleForPointInTime() && (baseline != null || !ivDependencies.isEmpty()
                        || cut.carry().rateRef().startsWith("mbdc:"))
                        ? encode(new Replay(active, baseline, event.eventId(), event.calculationConfigHash(), ivDependencies)) : null;
                if (replay != null && replay.length > MAX_REPLAY_BYTES) {
                    var missing = new Pending(cut, List.of("RETAINED_EVIDENCE_UNAVAILABLE"), active.contracts(), new TreeMap<>(),
                            false, active.expectedCalls());
                    replay = encode(new Replay(missing, baseline, event.eventId(), event.calculationConfigHash(), ivDependencies));
                }
                // No locally recovered exception is allowed after the first forward.
                for (var publication : publications) {
                    context().forward(new Record<>(publication.key(), publication.value(), now), publication.sink());
                }
                revisions.put(revisionKey, revisionBytes, revisionTime);
                if (authorityHead == null || !authorityHead.knowledgeCut().isAfter(event.knowledgeCut())) {
                    revisions.put(authorityKey, revisionBytes, marketTime);
                }
                for (var write : historyWrites.entrySet()) ivHistory.put(write.getKey(), write.getValue());
                if (replay != null) revisions.put("replay/" + scope, replay, marketTime);
                boolean replacesLiveBaseline = liveBaseline != null && claim != null
                        && claim.predecessorEvent().equals(liveBaseline.eventId());
                if (priorBytes != null && (liveBaseline == null || replacesLiveBaseline
                        || cut.marketCut().isAfter(liveBaseline.marketCut()) && !cut.knowledgeCut().isBefore(liveBaseline.knowledgeCut()))) {
                    prior.put(scope, priorBytes);
                } else if (replacesLiveBaseline) prior.delete(scope);
                complete(key, active, now, event.payload() == null ? "UNAVAILABLE" : event.completeness(),
                        active.conflict() ? "CONFLICTING_CAPTURE"
                                : active.captures().size() < active.expected().size() ? "CAPTURE_DEADLINE" : "EVALUATED");
                return calculation.next();
            }

            private void withdrawConflict(String key, Pending active, RevisionHead head, ChainCutAnalytics.Prior live, long now) {
                var incoming = active.cut();
                Instant known = incoming.knowledgeCut().isAfter(head.knowledgeCut()) ? incoming.knowledgeCut() : head.knowledgeCut();
                var evidence = CutIdentity.hash("conflicting-analytical-authority-v1", incoming.scope(), incoming.marketCut(),
                        head.authorityEvidence());
                var claim = new ChainCut.RevisionAuthority(head.eventId(), evidence, known, ChainCut.RevisionAction.WITHDRAW);
                var withdrawal = new ChainCut(incoming.epoch(), incoming.underlying(), incoming.exchange(), incoming.segment(),
                        incoming.expiry(), incoming.marketCut(), known, known, incoming.generation(), incoming.carry(),
                        List.of(), null, null, claim);
                publish(withdrawal.id().toString(), new Pending(withdrawal, List.of(), active.contracts(), new TreeMap<>(), true,
                        active.expectedCalls()), now, null, live, false);
                repairDependents(withdrawal, head.eventId(), null, now);
                complete(key, active, now, "REJECTED", "CONFLICTING_AUTHORITY");
            }

            private void repairDependents(ChainCut authority, UUID predecessor, ChainCutAnalytics.Prior replacement, long now) {
                var knowledge = authority.knowledgeCut();
                for (var retained : retained(authority.scope(), knowledge)) {
                    var original = retained.input();
                    var later = original.cut();
                    boolean baselineChanged = retained.baseline() != null && predecessor.equals(retained.baseline().eventId());
                    if ((!baselineChanged && !retained.ivDependencies().contains(predecessor))
                            || !authority.epoch().equals(later.epoch()) || !knowledge.isAfter(later.knowledgeCut())) continue;
                    String evidence = CutIdentity.hash("chain-dependency-repair-v1", authority.revisionAuthority().evidenceId(),
                            predecessor, retained.eventId());
                    boolean reconstruct = !original.captures().isEmpty() && later.carry().appliesAt(later.marketCut(), knowledge)
                            && (later.quantityEvidence() == null || later.quantityEvidence().appliesAt(later.marketCut(), knowledge));
                    var claim = new ChainCut.RevisionAuthority(retained.eventId(), evidence, knowledge,
                            reconstruct ? ChainCut.RevisionAction.REPLACE : ChainCut.RevisionAction.WITHDRAW,
                            reconstruct ? Boolean.TRUE : null);
                    var cut = new ChainCut(later.epoch(), later.underlying(), later.exchange(), later.segment(), later.expiry(),
                            later.marketCut(), knowledge, knowledge, later.generation(), later.carry(), later.scenarios(),
                            reconstruct ? later.quantityEvidence() : null, null, claim);
                    var sourcePrefix = original.retainedPrefix() == null ? later.prefix() : original.retainedPrefix();
                    var input = reconstruct ? new Pending(cut, original.expected(), original.contracts(), original.captures(),
                            false, original.expectedCalls(), sourcePrefix)
                            : new Pending(cut, List.of(), original.contracts(), new TreeMap<>(), false, original.expectedCalls());
                    var stored = prior.get(cut.scope());
                    var live = stored == null ? null : decode(stored, ChainCutAnalytics.Prior.class);
                    publish(cut.id().toString(), input, now, baselineChanged ? replacement : retained.baseline(), live, true);
                }
            }

            private boolean revokedReference(ChainCut cut, long now) {
                if (!cut.carry().rateRef().startsWith("mbdc:")) return false;
                try (var entries = revisions.backwardFetch("revoked/" + cut.scope() + "/" + cut.carry().rateRef(),
                        Math.max(0, now - Duration.ofMinutes(5).toMillis()), now)) {
                    return entries.hasNext();
                }
            }

            private void reconcileReference(String scope, ReferenceRevision correction) {
                if (scope == null || correction == null) return;
                long time = correction.knownAt().toEpochMilli();
                String evidence = CutIdentity.hash("managed-reference-correction-v1", scope, correction);
                String receipt = "reference/" + evidence;
                if (finished.fetch(receipt, time) != null) return;
                var restored = new java.util.HashMap<UUID, ChainCutAnalytics.Prior>();
                var transferred = new java.util.HashSet<String>();
                var historical = !correction.historicalContracts().isEmpty();
                if (historical) {
                    for (var contract : correction.historicalContracts()) {
                        String key = historyKey(scope, contract, analytics.policyId(), correction.previousHistoryReference());
                        var stored = ivHistory.get(key);
                        if (stored != null) {
                            var unaffected = LiveIvHistory.retainUnaffected(decode(stored, LiveIvHistory.State.class), correction::affects);
                            ivHistory.put(key, encode(unaffected));
                        }
                    }
                }
                int affected = 0;
                for (var replay : retained(scope, correction.knownAt())) {
                    var original = replay.input();
                    var oldCut = original.cut();
                    if (!correction.epoch().equals(oldCut.epoch()) || !correction.knownAt().isAfter(oldCut.knowledgeCut())) continue;
                    var baseline = replay.baseline();
                    boolean reprice = correction.affects(oldCut.carry().rateRef());
                    boolean baselineChanged = baseline != null && (restored.containsKey(baseline.eventId())
                            || baseline.carry() != null && correction.affects(baseline.carry().rateRef()));
                    boolean comparisonChanged = (affected > 0 || historical) && correction.replacement() != null
                            && historyReference(oldCut.carry()).equals(correction.replacement().ivHistoryReference());
                    if (!reprice && !baselineChanged && !comparisonChanged) continue;
                    var lastBytes = revisions.fetch(authorityKey(oldCut, replay.policy()), oldCut.marketCut().toEpochMilli());
                    if (lastBytes == null || !decode(lastBytes, RevisionHead.class).eventId().equals(replay.eventId())) continue;
                    var carry = reprice ? correction.replacement() : oldCut.carry();
                    boolean replace = !original.captures().isEmpty() && carry != null && carry.appliesAt(oldCut.marketCut(), correction.knownAt())
                            && (oldCut.quantityEvidence() == null
                                || oldCut.quantityEvidence().appliesAt(oldCut.marketCut(), correction.knownAt()));
                    var claim = new ChainCut.RevisionAuthority(replay.eventId(), evidence, correction.knownAt(),
                            replace ? ChainCut.RevisionAction.REPLACE : ChainCut.RevisionAction.WITHDRAW,
                            replace && !reprice ? Boolean.TRUE : null);
                    var cut = new ChainCut(oldCut.epoch(), oldCut.underlying(), oldCut.exchange(), oldCut.segment(), oldCut.expiry(),
                            oldCut.marketCut(), correction.knownAt(), correction.knownAt(), oldCut.generation(),
                            replace ? carry : oldCut.carry(), oldCut.scenarios(), replace ? oldCut.quantityEvidence() : null, null, claim);
                    if (replace && reprice && !historical) transferHistory(scope, replay, correction, transferred);
                    var proof = original.retainedPrefix() == null ? oldCut.prefix() : original.retainedPrefix();
                    var input = replace ? new Pending(cut, original.expected(), original.contracts(), original.captures(),
                            false, original.expectedCalls(), proof)
                            : new Pending(cut, List.of(), original.contracts(), new TreeMap<>(), false, original.expectedCalls());
                    var stored = prior.get(scope);
                    var live = stored == null ? null : decode(stored, ChainCutAnalytics.Prior.class);
                    restored.put(replay.eventId(), publish(cut.id().toString(), input, clock.millis(),
                            baselineChanged ? restored.get(baseline.eventId()) : baseline, live, true));
                    affected++;
                }
                var current = prior.get(scope);
                if (current != null) {
                    var baseline = decode(current, ChainCutAnalytics.Prior.class);
                    if (baseline.carry() != null && correction.affects(baseline.carry().rateRef())) {
                        prior.delete(scope);
                    }
                }
                revisions.put("revoked/" + scope + "/" + correction.previousRateReference(), new byte[]{1}, time);
                for (var alias : correction.equivalentRateReferences()) revisions.put("revoked/" + scope + "/" + alias, new byte[]{1}, time);
                finished.put(receipt, new byte[]{1}, time);
                metrics.counter("qfae.shadow.cut.reference.reconciled", "result", affected == 0 ? "no_retained_inputs" : "applied")
                        .increment();
            }

            private List<Replay> retained(String scope, Instant knowledge) {
                var snapshots = new ArrayList<Replay>();
                try (var rows = revisions.backwardFetch("replay/" + scope, knowledge.minusSeconds(299), knowledge)) {
                    while (rows.hasNext() && snapshots.size() < MAX_RETAINED_REPLACEMENTS) {
                        snapshots.add(decode(rows.next().value, Replay.class));
                    }
                }
                java.util.Collections.reverse(snapshots);
                return snapshots;
            }

            private void transferHistory(String scope, Replay replay, ReferenceRevision correction, java.util.Set<String> transferred) {
                for (var contract : replay.input().contracts()) {
                    var destination = historyKey(scope, contract, replay.policy(), correction.replacement().ivHistoryReference());
                    if (!transferred.add(destination)) continue;
                    var source = historyKey(scope, contract, replay.policy(), correction.previousHistoryReference());
                    var stored = ivHistory.get(source);
                    if (stored == null) continue;
                    var existing = ivHistory.get(destination);
                    var remaining = LiveIvHistory.retainUnaffected(decode(stored, LiveIvHistory.State.class), correction::affects);
                    if (existing != null) remaining = LiveIvHistory.merge(historyPolicy, remaining,
                            decode(existing, LiveIvHistory.State.class));
                    ivHistory.put(destination, encode(remaining));
                }
            }

            private ChainCutAnalytics.Envelope compactWithdrawal(Pending active, RevisionHead last, long now,
                                                                 String reason, String topic) {
                return analytics.withdrawn(active, last.contractEvents().keySet().stream().sorted().toList(),
                        Instant.ofEpochMilli(now), reason, topic);
            }

            private RevisionHead revision(ChainCutAnalytics.Envelope event, Map<UUID, UUID> contractEvents, UUID request) {
                var coverage = event.payload() == null ? null : event.payload().coverage();
                return new RevisionHead(event.eventId(), contractEvents, event.eligibleForPointInTime(),
                        coverage != null && coverage.sourcePrefixVerified(), coverage == null ? 0 : coverage.observed(),
                        coverage == null ? 0 : coverage.eligible(), event.knowledgeCut(),
                        event.revisionAuthority() == null ? null : event.revisionAuthority().evidenceId(), request,
                        historyReference(event.carryEvidence()));
            }

            private void complete(String key, Pending active, long now, String disposition, String reason) {
                lifecycle(active.cut(), disposition, reason, now);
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

    private static String authorityKey(ChainCut cut, String policy) {
        return "authority/" + cut.scope() + "/" + cut.marketCut() + "/" + policy;
    }

    private static String historyReference(ChainCut.Carry carry) {
        if (!carry.rateRef().startsWith("mbdc:")) return "";
        return carry.ivHistoryReference() == null ? carry.rateRef() : carry.ivHistoryReference();
    }

    private static String historyKey(String scope, UUID contract, String policy, String reference) {
        return scope + "/" + contract + "/" + policy + (reference.isEmpty() ? "" : "/" + reference);
    }

    record Publication(String sink, String key, byte[] value, UUID contractEvent) {}

    static List<Publication> prepare(String scope, ChainCutAnalytics.Envelope published, ChainCut cut,
                                     String topic, RevisionHead predecessor, Map<UUID, LiveIvHistory.Comparison> comparisons,
                                     java.util.function.Function<Object, byte[]> encode) {
        var legs = new java.util.HashMap<UUID, ChainCutAnalytics.Leg>();
        if (published.payload() != null) {
            for (var leg : published.payload().legs()) {
                if (legs.put(leg.contract(), leg) != null) throw new IllegalArgumentException("Duplicate output leg");
            }
        }
        var members = published.expectedContracts();
        if (members.size() > 256 || members.stream().distinct().count() != members.size()
                || !new java.util.HashSet<>(members).containsAll(legs.keySet())) {
            throw new IllegalArgumentException("Invalid output membership");
        }
        var outputMembers = new java.util.TreeSet<>(members);
        if (predecessor != null) outputMembers.addAll(predecessor.contractEvents().keySet());
        if (outputMembers.size() > 512) throw new IllegalArgumentException("Invalid replacement membership");
        var publications = new ArrayList<Publication>(outputMembers.size() + 1);
        byte[] chainBytes = encode.apply(published);
        if (chainBytes.length > 512 * 1024) throw new IllegalArgumentException("Chain output exceeds byte budget");
        publications.add(new Publication("chain-shadow-v2", scope, chainBytes, null));
        long totalBytes = chainBytes.length;
        for (var member : outputMembers) {
            var contract = ContractCutObservation.from(published, cut, member, legs.get(member), topic,
                    predecessor == null ? null : predecessor.contractEvents().get(member), comparisons.get(member));
            byte[] bytes = encode.apply(contract);
            totalBytes += bytes.length;
            if (bytes.length > 32 * 1024 || totalBytes > 2 * 1024 * 1024) {
                throw new IllegalArgumentException("Contract output exceeds byte budget");
            }
            publications.add(new Publication("contract-shadow-v2", member.toString(), bytes, contract.eventId()));
        }
        return List.copyOf(publications);
    }

    private static boolean valid(ChainCut.Capture part) {
        if (part.cut().revisionAuthority() != null && part.cut().prefix() == null) return false;
        return (!part.requiredRoutes().isEmpty() || part.cut().revisionAuthority() != null && part.route() == null)
                && part.requiredRoutes().size() <= 64
                && part.requiredRoutes().stream().distinct().count() == part.requiredRoutes().size()
                && (part.route() == null ? part.options().isEmpty() && part.futures().isEmpty()
                        && part.baselines().isEmpty() && part.spot() == null : part.requiredRoutes().contains(part.route()))
                && part.observedShardPrefix() >= 0 && part.expectedContracts().size() <= 256
                && part.expectedContracts().stream().distinct().count() == part.expectedContracts().size()
                && part.expectedCalls() >= 0 && part.expectedCalls() <= part.expectedContracts().size()
                && part.options().size() <= 32 && part.baselines().size() <= 32 && part.futures().size() <= 8
                && part.options().stream().allMatch(o -> applicableOption(part, o))
                && part.baselines().stream().allMatch(o -> applicableOption(part, o))
                && (part.spot() == null || applicableContext(part.cut(), part.spot(), CanonicalObservation.Product.SPOT)
                        && part.cut().underlying().equals(part.spot().instrument().canonicalId()))
                && part.futures().stream().allMatch(o -> applicableContext(part.cut(), o, CanonicalObservation.Product.FUTURE));
    }

    private static boolean applicableContext(ChainCut cut, CanonicalObservation o, CanonicalObservation.Product product) {
        return applicable(cut, o, product) && o.body() instanceof CanonicalObservation.Quote;
    }

    private static boolean applicableOption(ChainCut.Capture part, CanonicalObservation observation) {
        var cut = part.cut();
        if (!applicable(cut, observation, CanonicalObservation.Product.OPTION)
                || !(observation.body() instanceof CanonicalObservation.Quote)) return false;
        var binding = observation.instrument();
        return cut.segment().equals(binding.segment()) && cut.expiry().equals(observation.quality().effectiveExpiry())
                && part.expectedContracts().contains(binding.canonicalId());
    }

    private static boolean applicable(ChainCut cut, CanonicalObservation o, CanonicalObservation.Product product) {
        return o != null && o.instrument() != null && o.quality() != null && o.clocks() != null
                && o.instrument().product() == product && o.quality().eligible()
                && cut.underlying().equals(o.instrument().underlyingId()) && cut.exchange().equals(o.instrument().exchange())
                && cut.generation().equals(o.quality().referenceGeneration())
                && o.clocks().marketAt() != null && !o.clocks().marketAt().isAfter(cut.marketCut())
                && o.clocks().knownAt() != null && !o.clocks().knownAt().isAfter(cut.knowledgeCut());
    }

    static boolean sameObservationCapture(ChainCut.Capture a, ChainCut.Capture b) {
        return a.options().equals(b.options()) && a.futures().equals(b.futures()) && a.baselines().equals(b.baselines())
                && java.util.Objects.equals(a.spot(), b.spot());
    }
}
