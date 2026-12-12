package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

/** Reference acquisition and corrective requests run on the control plane. */
@Component
@DependsOnDatabaseInitialization
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-cuts-enabled", "chain-causal-enabled",
        "reference-refresh-enabled"}, havingValue = "true")
final class ShadowReferenceRefresh implements AutoCloseable {
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");
    private final Clock clock = Clock.systemUTC();
    private final ShadowRuntime runtime;
    private final RestClient http;
    private final ObjectMapper json;
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final MeterRegistry metrics;
    private final KafkaProducer<String, byte[]> producer;
    private final ThreadPoolTaskScheduler scheduler;
    private final ShadowTopology.CutTopics topics;
    private final ShadowConfiguration.Deployment deployment;
    private final Duration lease;
    private final Duration maxRateAge;
    private final String rateSeries;
    private final List<ChainCut.Automatic> scopes;
    private int cursor;

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Rate(String seriesId, String currency, String sourceOrganization, String sourceSeriesId, String sourceLineage,
                Instant publicationTimestamp, String sourceReference, LocalDate observationDate, LocalDate effectiveDate,
                Instant availabilityTimestamp, BigDecimal observedRate, String rateUnits, String quotingConvention,
                String validationStatus, int revision) {
        double continuous(Instant boundary, String expectedSeries, Duration maxAge) {
            if (!expectedSeries.equals(seriesId) || !"INR".equals(currency) || !"VALID".equals(validationStatus)
                    || sourceOrganization == null || sourceOrganization.isBlank() || revision < 1 || observedRate == null
                    || observationDate == null || effectiveDate == null || rateUnits == null
                    || availabilityTimestamp == null || availabilityTimestamp.isAfter(boundary)
                    || !boundary.isBefore(availabilityTimestamp.plus(maxAge))
                    || effectiveDate.isAfter(boundary.atZone(MARKET_ZONE).toLocalDate())
                    || !"CONTINUOUSLY_COMPOUNDED".equals(quotingConvention)) {
                throw new IllegalArgumentException("Rate unavailable under the configured pricing convention");
            }
            double rate = switch (rateUnits) {
                case "DECIMAL_PER_ANNUM" -> observedRate.doubleValue();
                case "PERCENT_PER_ANNUM" -> observedRate.movePointLeft(2).doubleValue();
                default -> throw new IllegalArgumentException("Unsupported rate units");
            };
            if (!Double.isFinite(rate)) throw new IllegalArgumentException("Nonfinite rate");
            return rate;
        }
    }

    record Evidence(Rate rate, List<JsonNode> specifications, JsonNode expirySession, ChainCut.Carry assumption,
                    String ivHistoryIdentity) {
        Evidence(Rate rate, List<JsonNode> specifications, JsonNode expirySession, ChainCut.Carry assumption) {
            this(rate, specifications, expirySession, assumption, null);
        }
    }
    record Head(String id, String content, Instant checkedAt, Instant acquiredAt, Instant validUntil,
                String document, Instant requestedAt) {}
    private record Withdrawal(String scope, String id, String reason, Instant knownAt, byte[] correction) {}
    private final Map<String, LocalDate> historicalCursor = new java.util.HashMap<>();

    ShadowReferenceRefresh(ShadowRuntime runtime, ObjectMapper json, JdbcTemplate jdbc, MeterRegistry metrics,
            @Value("${qfae.upstream.market-data-service.base-url:http://localhost:8080}") String url,
            @Value("${qfae.upstream.market-data-service.api-token:}") String token,
            @Value("${qfae.shadow.reference-rate-series:}") String rateSeries,
            @Value("${qfae.shadow.reference-lease:PT2M}") Duration lease,
            @Value("${qfae.shadow.reference-refresh-ms:15000}") long refreshMillis,
            @Value("${qfae.shadow.reference-max-rate-age:PT168H}") Duration maxRateAge) {
        if (token.isBlank() || !rateSeries.matches("[A-Za-z0-9_-]{1,80}")
                || lease.compareTo(Duration.ofSeconds(10)) < 0 || lease.compareTo(Duration.ofHours(1)) > 0
                || maxRateAge.isNegative() || maxRateAge.isZero() || maxRateAge.compareTo(Duration.ofDays(30)) > 0) {
            throw new IllegalArgumentException("Invalid shadow reference refresh policy");
        }
        this.json = ShadowConfiguration.codec(json);
        this.runtime = runtime;
        this.jdbc = jdbc;
        this.metrics = metrics;
        this.lease = lease;
        this.maxRateAge = maxRateAge;
        this.rateSeries = rateSeries;
        this.transactions = new TransactionTemplate(new DataSourceTransactionManager(Objects.requireNonNull(jdbc.getDataSource())));
        var settings = runtime.settings();
        deployment = Objects.requireNonNull(runtime.deployment());
        scopes = deployment.autoCuts() == null ? List.of() : List.copyOf(deployment.autoCuts());
        if (scopes.isEmpty() || scopes.size() > 32 || scopes.stream().map(ShadowReferenceRefresh::scopeName).distinct().count() != scopes.size()
                || refreshMillis < 1_000
                || refreshMillis > (lease.toMillis() - 5000) / scopes.size()) {
            throw new IllegalArgumentException("Reference refresh requires a bounded schedule within its lease");
        }
        topics = ShadowTopology.CutTopics.from(settings.namespace(), deployment.epoch());
        for (var scope : scopes) {
            jdbc.update("INSERT INTO shadow_reference_head(scope, status) VALUES (?, 'AWAITING_REFERENCE') ON CONFLICT DO NOTHING",
                    key(scopeName(scope)));
        }
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(1500);
        factory.setReadTimeout(2500);
        http = RestClient.builder().baseUrl(url).requestFactory(factory)
                .defaultHeaders(headers -> headers.setBearerAuth(token.trim())).build();
        producer = new KafkaProducer<>(Map.of("bootstrap.servers", settings.bootstrapServers(), "acks", "all",
                "enable.idempotence", true, "max.block.ms", 3000, "request.timeout.ms", 2500, "delivery.timeout.ms", 4000),
                new StringSerializer(), new ByteArraySerializer());
        scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("qfae-shadow-reference-");
        scheduler.setErrorHandler(error -> metrics.counter("qfae.shadow.reference.refresh", "result", "failed").increment());
        scheduler.initialize();
        scheduler.scheduleWithFixedDelay(this::refreshWhileRunning, clock.instant().plusMillis(refreshMillis),
                Duration.ofMillis(refreshMillis));
    }

    private void refreshWhileRunning() {
        if (runtime.isRunning()) refresh();
    }

    void refresh() {
        try {
            refreshScope();
        } finally {
            publishWithdrawal();
        }
    }

    private void refreshScope() {
        var scope = scopes.get(cursor);
        cursor = (cursor + 1) % scopes.size();
        Instant started = clock.instant();
        String key = key(scopeName(scope));
        if (!Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_scope_authority WHERE projected_scope = ? AND reference_mode = 'MANAGED')
                """, Boolean.class, key))) return;
        jdbc.update("INSERT INTO shadow_reference_head(scope, status) VALUES (?, 'AWAITING_REFERENCE') ON CONFLICT DO NOTHING", key);
        if (!started.isBefore(scope.expiry())) {
            update(key, started, scope.expiry(), null);
            return;
        }
        Evidence fetched;
        try {
            fetched = acquire(scope, started, key);
        } catch (RuntimeException | IOException unavailable) {
            update(key, started, scope.expiry(), null);
            metrics.counter("qfae.shadow.reference.refresh", "result", "unavailable").increment();
            return;
        }
        var head = update(key, started, scope.expiry(), fetched);
        if (head == null || head.id() == null) return;
        metrics.counter("qfae.shadow.reference.refresh", "result", "available").increment();
        try {
            refreshOlderRate(key, fetched.rate().observationDate(), started, scope.expiry());
        } catch (RuntimeException | IOException unavailable) {
            metrics.counter("qfae.shadow.reference.refresh", "result", "historical_unavailable").increment();
        }
        Instant now = clock.instant();
        if (!now.isBefore(head.validUntil()) || !now.isBefore(scope.expiry())) return;
        try {
            var cohort = scopes.stream().filter(item -> sameCohort(scope, item) && now.isBefore(item.expiry())).toList();
            if (cohort.size() > 16) cohort = List.of(scope);
            var cut = bind(scope.at(deployment.epoch(), deployment.references().generation(), now), head);
            if (cut == null || !claimRequest(key, head, now, cohort)) return;
            sendCoordinated(cut, scope, now, cohort);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception failed) {
            metrics.counter("qfae.shadow.reference.refresh", "result", "request_retry").increment();
        }
    }

    private void sendCoordinated(ChainCut primary, ChainCut.Automatic changed, Instant cutTime,
                                 List<ChainCut.Automatic> cohort) throws Exception {
        var cuts = new ArrayList<ChainCut>();
        cuts.add(primary);
        if (cohort.size() >= 2 && cohort.size() <= 16) {
            for (var sibling : cohort) {
                if (sibling.expiry().equals(changed.expiry()) || !cutTime.isBefore(sibling.expiry())) continue;
                var reference = read(key(scopeName(sibling)), false);
                if (reference == null || !sibling.carry().knownAndStarted(cutTime, cutTime)) continue;
                var cut = bind(sibling.at(deployment.epoch(), deployment.references().generation(), cutTime), reference);
                if (cut != null) cuts.add(cut);
            }
        }
        var pending = new ArrayList<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>>();
        for (var cut : cuts) {
            pending.add(producer.send(new ProducerRecord<>(topics.admissions(), cut.scope(), json.writeValueAsBytes(cut))));
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        for (var ack : pending) ack.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        if (cuts.size() != cohort.size()) {
            var output = new ShadowTopology.CutLifecycle(primary.id().toString(), "reference", "INCOMPLETE",
                    "EXPIRY_REFERENCE_UNAVAILABLE", null);
            producer.send(new ProducerRecord<>(topics.lifecycle(), primary.scope(), json.writeValueAsBytes(output)))
                    .get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        }
    }

    static boolean sameCohort(ChainCut.Automatic left, ChainCut.Automatic right) {
        return left.underlying().equals(right.underlying()) && left.exchange().equals(right.exchange())
                && left.segment().equals(right.segment()) && left.cadenceSeconds() == right.cadenceSeconds();
    }

    private void publishWithdrawal() {
        var pending = jdbc.query("""
                WITH selected AS (
                    SELECT pending.scope, pending.evidence_id FROM shadow_reference_withdrawal pending
                    WHERE pending.published_at IS NULL AND pending.retry_at <= statement_timestamp()
                      AND (pending.correction IS NULL OR starts_with(pending.scope, ?) AND NOT EXISTS (
                          SELECT 1 FROM shadow_reference_withdrawal predecessor
                          WHERE predecessor.scope = pending.scope AND predecessor.published_at IS NULL
                            AND (predecessor.correction_known_second, predecessor.correction_known_nano, predecessor.evidence_id)
                                < (pending.correction_known_second, pending.correction_known_nano, pending.evidence_id)))
                    ORDER BY pending.retry_at, pending.scope, pending.evidence_id LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE shadow_reference_withdrawal w SET retry_at = statement_timestamp() + interval '30 seconds'
                FROM selected s WHERE w.scope = s.scope AND w.evidence_id = s.evidence_id
                RETURNING w.scope, w.evidence_id, w.reason, w.known_at, w.correction::text
                """, (rs, row) -> {
            String correction = rs.getString(5);
            return new Withdrawal(rs.getString(1), rs.getString(2), rs.getString(3), instant(rs, 4),
                    correction == null ? null : correction.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }, topics.observations() + "|");
        if (pending.isEmpty()) return;
        var renewal = pending.getFirst();
        try {
            if (renewal.correction() != null) {
                String scope = renewal.scope().substring((topics.observations() + "|").length());
                var correction = new ProducerRecord<String, byte[]>(topics.work(), null, renewal.knownAt().toEpochMilli(),
                        scope, renewal.correction());
                correction.headers().add(ChainCutCoordinator.REFERENCE_REVISION_HEADER, new byte[]{1});
                producer.send(correction).get(5, TimeUnit.SECONDS);
            }
            var output = new ShadowTopology.CutLifecycle("mbdc:" + renewal.id(), "reference", "WITHDRAWN",
                    renewal.reason(), null);
            producer.send(new ProducerRecord<>(topics.lifecycle(), null, renewal.knownAt().toEpochMilli(),
                    renewal.scope(), json.writeValueAsBytes(output))).get(5, TimeUnit.SECONDS);
            jdbc.update("""
                    UPDATE shadow_reference_withdrawal SET published_at = clock_timestamp()
                    WHERE scope = ? AND evidence_id = ? AND published_at IS NULL
                    """, renewal.scope(), renewal.id());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception failed) {
            metrics.counter("qfae.shadow.reference.refresh", "result", "withdrawal_retry").increment();
        }
    }

    private boolean claimRequest(String scope, Head head, Instant now, List<ChainCut.Automatic> cohort) {
        if (head.requestedAt() != null && now.isBefore(head.requestedAt().plusSeconds(30))) return false;
        String[] scopeIds = cohort.stream().map(ShadowReferenceRefresh::scopeName).map(this::key).toArray(String[]::new);
        return jdbc.update("""
                UPDATE shadow_reference_head h SET requested_at = ?
                WHERE h.scope = ? AND h.evidence_id = ? AND h.valid_until > ?
                    AND (h.requested_at IS NULL OR h.requested_at <= ?)
                    AND NOT EXISTS (
                        SELECT 1 FROM shadow_chain_latest_eligible c
                        WHERE c.scope = h.scope AND c.payload #>> '{carryEvidence,rateRef}' = 'mbdc:' || h.evidence_id
                          AND (SELECT count(DISTINCT member.scope) FROM shadow_chain_latest_eligible member
                               WHERE member.scope = ANY(?::text[]) AND member.policy_id = c.policy_id
                                 AND (member.market_second, member.market_nano, member.knowledge_second, member.knowledge_nano)
                                     = (c.market_second, c.market_nano, c.knowledge_second, c.knowledge_nano)
                                 AND member.payload #>> '{payload,spotContext,observationId}'
                                     = c.payload #>> '{payload,spotContext,observationId}') = ?
                    )
                """, sqlTime(now), scope, head.id(), sqlTime(now), sqlTime(now.minusSeconds(30)), scopeIds, scopeIds.length) == 1;
    }

    /** Called by the bounded admission listener, independently of Streams shard owners. */
    ChainCut bind(ChainCut cut) {
        String scope = key(cut.scope());
        String mode = jdbc.query("SELECT reference_mode FROM shadow_scope_authority WHERE projected_scope = ?",
                (rs, row) -> rs.getString(1), scope).stream().findFirst().orElse(null);
        if ("UNMANAGED".equals(mode) && scopes.stream().noneMatch(item -> scopeName(item).equals(cut.scope()))) return cut;
        if (!"MANAGED".equals(mode)) return null;
        var head = read(scope, false);
        return head == null ? null : bind(cut, head);
    }

    private ChainCut bind(ChainCut cut, Head head) {
        if (head.id() == null || head.acquiredAt().isAfter(cut.knowledgeCut()) || !clock.instant().isBefore(head.validUntil())) return null;
        try {
            var evidence = json.readValue(head.document(), Evidence.class);
            var assumption = evidence.assumption();
            if (!assumption.appliesAt(cut.marketCut(), cut.knowledgeCut())) return null;
            var rate = evidence.rate();
            Instant effective = rate.effectiveDate().atStartOfDay(MARKET_ZONE).toInstant();
            if (cut.marketCut().isBefore(effective)) return null;
            var carry = new ChainCut.Carry(rate.continuous(cut.knowledgeCut(), rateSeries, maxRateAge), assumption.yield(),
                    "mbdc:" + head.id(), assumption.yieldRef(), effective, head.validUntil(), head.acquiredAt(),
                    evidence.ivHistoryIdentity());
            return new ChainCut(cut.epoch(), cut.underlying(), cut.exchange(), cut.segment(), cut.expiry(), cut.marketCut(),
                    cut.knowledgeCut(), cut.deadline(), cut.generation(), carry, cut.scenarios(), cut.quantityEvidence(), null);
        } catch (IOException | IllegalArgumentException invalid) {
            return null;
        }
    }

    private Evidence acquire(ChainCut.Automatic scope, Instant boundary, String scopeKey) throws IOException {
        var rateDocument = get("/api/v1/reference-data/risk-free-rate/{id}?asOf={at}&maxAge={age}",
                rateSeries, boundary, maxRateAge);
        if (!"AVAILABLE".equals(rateDocument.path("availabilityStatus").asText())) throw new IllegalArgumentException("Stale rate");
        var rate = json.treeToValue(rateDocument.path("observation"), Rate.class);
        var latest = readLastVerified(scopeKey);
        if (latest != null) {
            var last = json.readValue(latest.document(), Evidence.class).rate();
            if (rate.observationDate().isBefore(last.observationDate())) {
                // A fresh late import can be the most recently available row without being the current observation date.
                rate = exactRate(last.observationDate(), boundary);
            }
        }
        rate.continuous(boundary, rateSeries, maxRateAge);
        var expiryDate = scope.expiry().atZone(MARKET_ZONE).toLocalDate();
        if (!"NSE".equals(scope.exchange()) || !List.of("NFO", "FNO", "NSE_FNO").contains(scope.segment())) {
            throw new IllegalArgumentException("No supported reference calendar for configured scope");
        }
        var expirySession = get("/api/v1/calendar/schedule/NSE_FNO?date={date}", expiryDate);
        if (!expiryDate.toString().equals(expirySession.path("date").asText())
                || !"NSE_FNO".equals(expirySession.path("segment").asText())
                || !expirySession.path("isTradingDay").asBoolean()
                || !scope.expiry().equals(expiryDate.atTime(LocalTime.parse(expirySession.path("tradingEnd").asText()))
                        .atZone(MARKET_ZONE).toInstant())) {
            throw new IllegalArgumentException("Reference calendar no longer supports the pinned expiry");
        }
        var expected = deployment.references().entries().stream()
                .filter(entry -> entry.binding().product() == CanonicalObservation.Product.OPTION)
                .filter(entry -> scope.underlying().equals(entry.binding().underlyingId())
                        && scope.exchange().equals(entry.binding().exchange()) && scope.segment().equals(entry.binding().segment())
                        && scope.expiry().equals(entry.expiresAt()) && !entry.knownAt().isAfter(boundary)
                        && !entry.effectiveFrom().isAfter(boundary)
                        && (entry.effectiveTo() == null || boundary.isBefore(entry.effectiveTo())))
                .sorted(java.util.Comparator.comparing(e -> e.binding().canonicalId())).toList();
        if (expected.isEmpty() || expected.size() > 128) throw new IllegalArgumentException("Unsupported reference cohort bounds");
        var specs = new java.util.TreeMap<UUID, JsonNode>();
        var providers = expected.stream().collect(java.util.stream.Collectors.groupingBy(
                entry -> entry.binding().provider(), java.util.TreeMap::new, java.util.stream.Collectors.toList()));
        for (var provider : providers.entrySet()) {
            if (!clock.instant().isBefore(boundary.plus(lease))) throw new IllegalArgumentException("Reference polling deadline");
            var ids = provider.getValue().stream().map(entry -> entry.binding().canonicalId()).toList();
            var response = readResponse(http.post().uri("/api/v1/reference-data/contract-specs/observed-batch")
                    .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                    .body(Map.of("canonicalInstrumentIds", ids, "provider", provider.getKey().toUpperCase(Locale.ROOT),
                            "observedAsOf", boundary.toString())), 192 * 1024);
            if (!response.isArray() || response.size() != ids.size()) throw new IllegalArgumentException("Incomplete specification batch");
            for (var specification : response) {
                var id = UUID.fromString(specification.path("canonicalInstrumentId").asText());
                if (!ids.contains(id) || specs.putIfAbsent(id, specification) != null) {
                    throw new IllegalArgumentException("Ambiguous specification batch");
                }
            }
        }
        for (var entry : expected) {
            var b = entry.binding();
            checkSpecification(specs.get(b.canonicalId()), b, boundary);
        }
        return new Evidence(rate, List.copyOf(specs.values()), expirySession, scope.carry());
    }

    private Rate exactRate(LocalDate date, Instant boundary) throws IOException {
        var result = get("/api/v1/reference-data/risk-free-rate/{series}/observations/{date}?knownBy={at}&maxAge={age}",
                rateSeries, date, boundary, maxRateAge);
        if (!"AVAILABLE".equals(result.path("availabilityStatus").asText())) throw new IllegalArgumentException("No exact rate evidence");
        var rate = json.treeToValue(result.path("observation"), Rate.class);
        if (!date.equals(rate.observationDate())) throw new IllegalArgumentException("Exact rate date differs");
        rate.continuous(boundary, rateSeries, maxRateAge);
        return rate;
    }

    private void refreshOlderRate(String scope, LocalDate currentDate, Instant started, Instant expiry) throws IOException {
        var cursor = historicalCursor.getOrDefault(scope, currentDate);
        var candidates = jdbc.query("""
                SELECT evidence_id, content_id, acquired_at, evidence::text
                FROM shadow_reference_evidence
                WHERE scope = ? AND evidence #>> '{rate,observationDate}' < ?
                  AND acquired_at >= ?
                ORDER BY evidence #>> '{rate,observationDate}' DESC,
                    (evidence #>> '{rate,revision}')::integer DESC, acquired_at DESC, evidence_id
                LIMIT 1
                """, (rs, row) -> new Head(rs.getString(1), rs.getString(2), null, instant(rs, 3), null, rs.getString(4), null),
                scope, cursor.toString(), sqlTime(started.minus(maxRateAge).minus(Duration.ofDays(2))));
        if (candidates.isEmpty()) {
            historicalCursor.remove(scope);
            return;
        }
        var previous = candidates.getFirst();
        var before = json.readValue(previous.document(), Evidence.class);
        var date = before.rate().observationDate();
        historicalCursor.put(scope, date);
        var rate = exactRate(date, started);
        var incoming = new Evidence(rate, before.specifications(), before.expirySession(), before.assumption());
        if (!rateCorrection(before, incoming)) return;
        Instant acquired = clock.instant();
        String content = CutIdentity.hash(incoming);
        String id = CutIdentity.hash(scope, content, acquired);
        String history = before.ivHistoryIdentity() == null ? "mbdc:" + previous.id() : before.ivHistoryIdentity();
        var carry = new ChainCut.Carry(rate.continuous(acquired, rateSeries, maxRateAge), before.assumption().yield(),
                "mbdc:" + id, before.assumption().yieldRef(), rate.effectiveDate().atStartOfDay(MARKET_ZONE).toInstant(),
                expiry, acquired, history);
        var contracts = before.specifications().stream().map(spec -> UUID.fromString(spec.path("canonicalInstrumentId").asText()))
                .distinct().sorted().toList();
        var document = json.writeValueAsString(new Evidence(rate, before.specifications(), before.expirySession(), before.assumption(), history));
        transactions.executeWithoutResult(status -> {
            // Serialize with live refresh and with other observers of this scope.
            var active = read(scope, true);
            if (active == null || !Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT EXISTS (SELECT 1 FROM shadow_reference_evidence WHERE scope = ? AND evidence_id = ?
                    AND evidence #>> '{rate,observationDate}' > ?) AND NOT EXISTS (
                        SELECT 1 FROM shadow_reference_withdrawal WHERE scope = ? AND evidence_id = ? AND correction IS NOT NULL)
                    """, Boolean.class, scope, active.id(), date.toString(), scope, previous.id()))) return;
            var command = new ChainCutCoordinator.ReferenceRevision(deployment.epoch(), "mbdc:" + previous.id(),
                    history, acquired, carry, equivalentReferences(scope, previous), contracts);
            try {
                withdraw(scope, previous.id(), acquired, "HISTORICAL_RATE_CORRECTED", json.writeValueAsString(command));
            } catch (IOException invalid) {
                throw new IllegalStateException("Cannot encode verified historical correction", invalid);
            }
            jdbc.update("""
                    INSERT INTO shadow_reference_evidence(scope, evidence_id, content_id, acquired_at, evidence)
                    VALUES (?, ?, ?, ?, ?::jsonb)
                    """, scope, id, content, sqlTime(acquired), document);
        });
    }

    static void checkSpecification(JsonNode spec, CanonicalObservation.Binding b, Instant boundary) {
        if (!b.canonicalId().toString().equals(spec.path("canonicalInstrumentId").asText())
                || !b.provider().equalsIgnoreCase(spec.path("provider").asText())
                || !Long.toString(b.providerToken()).equals(spec.path("providerInstrumentId").asText())
                || !"ACTIVE".equals(spec.path("tradingStatus").asText())
                || b.lotSize() == null || b.lotSize() != spec.path("lotSize").asInt()
                || b.tickSize() == null || !spec.path("tickSize").isNumber()
                || b.tickSize().compareTo(spec.path("tickSize").decimalValue()) != 0
                || spec.path("recordVersion").asInt() < 1
                || Instant.parse(spec.path("effectiveFrom").asText()).isAfter(boundary)
                || Instant.parse(spec.path("sourceObservedAt").asText()).isAfter(boundary)) {
            throw new IllegalArgumentException("MBDC contract specification does not support the pinned cohort");
        }
    }

    private JsonNode get(String path, Object... vars) throws IOException {
        return readResponse(http.get().uri(path, vars), 32768);
    }

    private JsonNode readResponse(RestClient.RequestHeadersSpec<?> request, int maxBytes) throws IOException {
        byte[] bytes = request.exchange((ignored, response) -> {
            if (!response.getStatusCode().is2xxSuccessful()) throw new IllegalArgumentException("MBDC evidence unavailable");
            return response.getBody().readNBytes(maxBytes + 1);
        });
        if (bytes == null || bytes.length > maxBytes) throw new IllegalArgumentException("Reference response bounds");
        return json.readTree(bytes);
    }

    private Head update(String scope, Instant started, Instant expiry, Evidence evidence) {
        return transactions.execute(status -> {
            var previous = read(scope, true);
            if (previous.checkedAt() != null && !started.isAfter(previous.checkedAt())) return null;
            Instant acquired = clock.instant();
            var verified = previous.id() == null ? readLastVerified(scope) : previous;
            if (evidence == null || !followsVerified(verified, evidence)) {
                withdraw(scope, previous.id(), acquired, acquired.isBefore(expiry) ? "REFERENCE_UNAVAILABLE" : "EXPIRED");
                jdbc.update("""
                        UPDATE shadow_reference_head SET evidence_id = NULL, valid_until = NULL,
                            status = 'REFERENCE_UNAVAILABLE', checked_at = ?, requested_at = NULL WHERE scope = ?
                        """, sqlTime(started), scope);
                return null;
            }
            Instant until = started.plus(lease);
            var rateExpiry = evidence.rate().availabilityTimestamp().plus(maxRateAge);
            if (rateExpiry.isBefore(until)) until = rateExpiry;
            if (expiry.isBefore(until)) until = expiry;
            if (!acquired.isBefore(until)) return null;
            String content = CutIdentity.hash(evidence);
            boolean unchanged = content.equals(previous.content()) && started.isBefore(previous.validUntil());
            String id = unchanged ? previous.id() : CutIdentity.hash(scope, content, acquired);
            var document = unchanged ? previous.document() : json.valueToTree(new Evidence(evidence.rate(),
                    evidence.specifications(), evidence.expirySession(), evidence.assumption(),
                    historyIdentity(verified, evidence, id))).toString();
            if (!unchanged) {
                var command = correction(scope, verified, evidence, id, acquired, until);
                withdraw(scope, command == null ? previous.id() : verified.id(), acquired, "REFERENCE_SUPERSEDED", command);
                jdbc.update("""
                        INSERT INTO shadow_reference_evidence(scope, evidence_id, content_id, acquired_at, evidence)
                        VALUES (?, ?, ?, ?, ?::jsonb)
                        """, scope, id, content, sqlTime(acquired), document);
            }
            Instant requested = unchanged ? previous.requestedAt() : null;
            jdbc.update("""
                    UPDATE shadow_reference_head SET evidence_id = ?, last_verified_id = ?, checked_at = ?, valid_until = ?,
                        status = 'AVAILABLE', requested_at = ? WHERE scope = ?
                    """, id, id, sqlTime(started), sqlTime(until), requested == null ? null : sqlTime(requested), scope);
            return new Head(id, content, started, unchanged ? previous.acquiredAt() : acquired, until, document, requested);
        });
    }

    private String historyIdentity(Head previous, Evidence next, String id) {
        if (previous == null) return "mbdc:" + id;
        try {
            var before = json.readValue(previous.document(), Evidence.class);
            if (ordinaryProgression(before, next) || CutIdentity.hash(next).equals(previous.content())) {
                return before.ivHistoryIdentity() == null ? "mbdc:" + previous.id() : before.ivHistoryIdentity();
            }
            return "mbdc:" + id;
        } catch (IOException invalid) {
            throw new IllegalStateException("Cannot decode stored IV reference continuity", invalid);
        }
    }

    static boolean ordinaryProgression(Evidence before, Evidence after) {
        return after.rate().observationDate().isAfter(before.rate().observationDate())
                && after.rate().effectiveDate().isAfter(before.rate().effectiveDate())
                && sameNonRateEvidence(before, after);
    }

    static boolean rateCorrection(Evidence before, Evidence after) {
        return sameNonRateEvidence(before, after)
                && Objects.equals(before.rate().sourceOrganization(), after.rate().sourceOrganization())
                && Objects.equals(before.rate().sourceSeriesId(), after.rate().sourceSeriesId())
                && before.rate().effectiveDate().equals(after.rate().effectiveDate())
                && before.rate().observationDate().equals(after.rate().observationDate())
                && after.rate().revision() > before.rate().revision() && follows(before, after);
    }

    private static boolean sameNonRateEvidence(Evidence before, Evidence after) {
        return after.specifications().equals(before.specifications())
                && Objects.equals(after.expirySession(), before.expirySession())
                && Objects.equals(after.assumption(), before.assumption());
    }

    private String correction(String scope, Head previous, Evidence incoming, String id, Instant acquired, Instant until) {
        if (previous == null) return null;
        try {
            var before = json.readValue(previous.document(), Evidence.class);
            if (ordinaryProgression(before, incoming) || CutIdentity.hash(incoming).equals(previous.content())) return null;
            var rate = incoming.rate();
            ChainCut.Carry replacement = rateCorrection(before, incoming)
                    ? new ChainCut.Carry(rate.continuous(acquired, rateSeries, maxRateAge), incoming.assumption().yield(),
                            "mbdc:" + id, incoming.assumption().yieldRef(), rate.effectiveDate().atStartOfDay(MARKET_ZONE).toInstant(),
                            until, acquired, "mbdc:" + id) : null;
            var command = new ChainCutCoordinator.ReferenceRevision(deployment.epoch(), "mbdc:" + previous.id(),
                    before.ivHistoryIdentity() == null ? "mbdc:" + previous.id() : before.ivHistoryIdentity(),
                    acquired, replacement, equivalentReferences(scope, previous));
            return json.writeValueAsString(command);
        } catch (IOException invalid) {
            throw new IllegalStateException("Cannot encode verified dependency correction", invalid);
        }
    }

    private List<String> equivalentReferences(String scope, Head previous) {
        return jdbc.queryForList("""
                SELECT 'mbdc:' || evidence_id FROM shadow_reference_evidence
                WHERE scope = ? AND content_id = ? AND evidence_id <> ?
                ORDER BY acquired_at DESC, evidence_id LIMIT 32
                """, String.class, scope, previous.content(), previous.id());
    }

    private void withdraw(String scope, String id, Instant knownAt, String reason) {
        withdraw(scope, id, knownAt, reason, null);
    }

    private void withdraw(String scope, String id, Instant knownAt, String reason, String correction) {
        if (id == null) return;
        jdbc.update("""
                INSERT INTO shadow_reference_withdrawal(scope, evidence_id, reason, known_at, retry_at, correction,
                    correction_known_second, correction_known_nano)
                VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?)
                ON CONFLICT (scope, evidence_id) DO UPDATE SET correction = EXCLUDED.correction,
                    correction_known_second = EXCLUDED.correction_known_second, correction_known_nano = EXCLUDED.correction_known_nano,
                    retry_at = EXCLUDED.retry_at, published_at = NULL
                WHERE shadow_reference_withdrawal.correction IS NULL AND EXCLUDED.correction IS NOT NULL
                """, scope, id, reason, sqlTime(knownAt), sqlTime(knownAt), correction,
                correction == null ? null : knownAt.getEpochSecond(), correction == null ? null : knownAt.getNano());
    }

    private Head readLastVerified(String scope) {
        return jdbc.query("""
                SELECT e.evidence_id, e.content_id, e.acquired_at, e.evidence::text
                FROM shadow_reference_head h JOIN shadow_reference_evidence e
                    ON e.scope = h.scope AND e.evidence_id = h.last_verified_id WHERE h.scope = ?
                """, (rs, row) -> new Head(rs.getString(1), rs.getString(2), null, instant(rs, 3), null,
                rs.getString(4), null), scope).stream().findFirst().orElse(null);
    }

    private boolean followsVerified(Head previous, Evidence incoming) {
        if (previous == null) return true;
        try {
            return follows(json.readValue(previous.document(), Evidence.class), incoming);
        } catch (IOException invalid) {
            throw new IllegalStateException("Cannot decode stored reference evidence", invalid);
        }
    }

    static boolean follows(Evidence before, Evidence after) {
        var previous = before.rate();
        var incoming = after.rate();
        if (!previous.seriesId().equals(incoming.seriesId())) return false;
        int date = incoming.observationDate().compareTo(previous.observationDate());
        if (date < 0 || date == 0 && (incoming.revision() < previous.revision()
                || incoming.revision() == previous.revision() && !incoming.equals(previous))) return false;
        var specsById = new java.util.HashMap<String, JsonNode>();
        for (var spec : before.specifications()) specsById.put(specificationKey(spec), spec);
        for (var spec : after.specifications()) {
            var earlier = specsById.get(specificationKey(spec));
            if (earlier == null) continue;
            int version = spec.path("recordVersion").asInt();
            int priorVersion = earlier.path("recordVersion").asInt();
            if (version < priorVersion || version == priorVersion && !earlier.equals(spec)) return false;
        }
        return true;
    }

    private static String specificationKey(JsonNode spec) {
        return spec.path("canonicalInstrumentId").asText() + "/" + spec.path("provider").asText();
    }

    private Head read(String scope, boolean lock) {
        return jdbc.query("""
                SELECT h.evidence_id, e.content_id, h.checked_at, e.acquired_at, h.valid_until, e.evidence, h.requested_at
                FROM shadow_reference_head h LEFT JOIN shadow_reference_evidence e
                    ON e.scope = h.scope AND e.evidence_id = h.evidence_id WHERE h.scope = ?
                """ + (lock ? " FOR UPDATE OF h" : ""), (rs, row) -> new Head(rs.getString(1), rs.getString(2),
                instant(rs, 3), instant(rs, 4), instant(rs, 5), rs.getString(6), instant(rs, 7)), scope)
                .stream().findFirst().orElse(null);
    }

    private static Instant instant(java.sql.ResultSet rs, int column) throws java.sql.SQLException {
        var value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    private static OffsetDateTime sqlTime(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private String key(String scope) {
        return topics.observations() + "|" + scope;
    }

    static String scopeName(ChainCut.Automatic scope) {
        return scope.underlying() + "/" + scope.exchange() + "/" + scope.segment() + "/" + scope.expiry();
    }

    @Override
    public void close() {
        scheduler.shutdown();
        producer.close(Duration.ofSeconds(3));
    }
}
