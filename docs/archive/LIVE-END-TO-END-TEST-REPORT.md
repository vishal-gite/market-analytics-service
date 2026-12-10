# Live End-to-End Validation Report — Service 1 + Service 2

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

## A. Executive summary

- **Observation date/time:** 2026-11-11, approximately 09:44–09:50 IST (04:14–04:20 UTC).
- **Market session:** `NSE_FNO` and `NSE_EQUITY` reported `REGULAR_TRADING`; the current NSE schedule was 09:15–15:30 IST and the date was a trading day.
- **Authentication:** Manual Kite authentication was confirmed by the user. The existing status API reported `ACTIVE` and healthy. No credential or token values are included here.
- **Overall result: FAIL / BLOCKED.** The Kite WebSocket connected and decoded quote packets, but no normalized tick passed quality validation, no normalized tick was published to Kafka, and Service 2 received no tick events. Repeated subscription reconciliation failures are the primary blocker.
- **Scope limitation:** The first live sample did not pass the ingestion/Kafka gates, so no subscription expansion or 10–15-minute performance run was attempted. No orders, manual subscriptions, backfills, synthetic events, manual analytics processing, or publish requests were issued. No source or infrastructure configuration was changed.

## B. Runtime and readiness

| Component | Runtime identity | Status / readiness |
|---|---|---|
| Service 1 | `market-data-service:latest`, container `e29e5c5ac95a`, version `1.0.0-SNAPSHOT` | Container running; Kite WebSocket `CONNECTED`; `/actuator/health` returned HTTP 503 / `DOWN`. Readiness and liveness subgroup endpoints returned 404. No Docker health status was configured/reported. |
| Service 2 | `market-analytics-service:latest`, container `b5fc3bff71b2`, version `0.0.1-SNAPSHOT` | Container running and Docker healthy; `/actuator/health/readiness` was UP. It had 23 prior restarts; none were initiated during this validation. |
| PostgreSQL | `timescale/timescaledb-ha:pg16`, container `9ebcbc28921d` | Running and healthy. |
| Redis | `redis:7-alpine`, container `d605f9fbba17` | Running and healthy. |
| Kafka | `apache/kafka:3.9.0`, container `68944d88468f` | Running and healthy. |

Service 2 successfully connected to Service 1 and read its authenticated APIs. Service 2 activated instrument master version `209d360c-99f6-4547-b0dc-02cacc071acf` (3,308 instruments loaded, 0 rejected). Service 1 reported 121,085 instruments and 97,517 derivatives in its active master version.

Service 1's health endpoint exposes only the aggregate `DOWN` response in this deployment; requests to readiness/liveness and individual health contributors returned 404. The specific contributor causing `DOWN` therefore could not be established through the running API. The WebSocket connectivity API nevertheless reported a connected, non-stalled socket.

## C. Service 1 live-data findings

### Kite, market session, and instruments

- Kite status was `ACTIVE` and healthy; WebSocket `WS_CONN_0` was `CONNECTED`, with 0 reconnects and a recent heartbeat. At the final observation it reported 177 frames and 5,910 bytes. Those counters do not expose tick payloads or instrument identities.
- The Service 1 ingestion metric reported 55 successfully decoded packets, all exposed under the `INDEX_QUOTE` type. No raw quote values or exchange timestamps were available through the read-only evidence collected.
- Current market status was `REGULAR_TRADING` at 09:50:39 IST. The schedule response also said `isTradingDay=true`, with trading hours 09:15–15:30. Its `state=CLOSED` is calculated by `TradingCalendarServiceImpl` at the requested date's start of day (`date.atStartOfDay(IST)`), so it is not the current-session state and does not contradict `/status`.
- The existing subscription summary contained only four `FULL` subscriptions: `NIFTY 50`, `NIFTY BANK`, `NIFTY FIN SERVICE`, and `INDIA VIX`. Each was marked `DISPATCHED`; none had an observed-data timestamp. No option or futures subscription was active, and no active broker acceptance was independently established.
- Service 1 source configuration uses `marketdata.subscription.options.atm-wing-count: 10`, not a target of 80 CE + 80 PE. The fixed-wing strategy can select up to 21 strikes (ATM plus ten on either side) per option type and expiry, subject to availability and other selection caps. No option-selection run or live option subscription was completed.
- The NIFTY expiry API and active-version `derivative_contracts` table included expiry `2026-11-09` on the 2026-11-11 test date (294 contracts in that expiry). This is an expired expiry exposed by the active master. No expired contract was subscribed or traded.

### Ingestion, subscriptions, Kafka, and candles

- Reconciliation logs repeatedly reported a plan of `Add: 3, Remove: 4`, unsubscribed four tokens, then failed at `JdbcSubscriptionRepository.upsertBatch` with `NullPointerException` because `SubscriptionRecord.currentMode()` was null when `.name()` was called (line 125). The scheduled reconciliation interval is 30 seconds. The failure was observed more than once.
- At the final metric snapshot, `marketdata.quality.ticks.passed=0`, `marketdata.quality.ticks.quarantined=0`, `marketdata.publishing.events.success=0`, and `marketdata.publishing.events.failed=0`. The end-to-end latency timer had 0 observations.
- All 16 partitions of `marketdata.ticks.normalized` had log-end offset 0. The configured Service 2 group was assigned partitions, but with no records in the topic this is not evidence of live consumption. The inspected 1m, 5m, and 15m candle topics also had zero log-end offsets.
- The `market_ticks` table had 0 rows. The 1m candle table had 13,213 rows, with its newest bucket at `2026-11-09 10:09:00Z`; there were no candles in the 15 minutes before the live observation.
- No live option/futures quote, live candle, raw-versus-normalized comparison, or broker subscription acceptance sample was available.

## D. Service 2 live-analytics findings

- The automatic trigger configuration defaults to enabled for underlying, option, futures, and startup recovery. Runtime trigger queue depth and active calculations were both 0. With no normalized tick in Kafka, automatic routing and analytics calculations were **not live-verified**.
- The consumer group was connected and assigned partitions; normalized-tick topic offsets remained at zero, so no live tick was consumed or traced.
- Read-only API results: `/api/v1/analytics/health` returned 200; underlying analytics, option-chain, and liquidity GETs returned 404 because no corresponding live market state was available. No processing or publication POST endpoint was called.
- Service 2 PostgreSQL snapshots had zero rows in pricing, Greeks, outbox, option-chain, liquidity, and underlying-volatility tables at the observation. Redis reported no keys in `db0`. These are absence-of-output observations, not proof that all persistence code paths were exercised.
- No live IV, Greeks, pricing, liquidity, option-chain, futures basis, or analytics publication was produced. No latency or throughput SLO measurement was possible.
- The coordinator remains an in-memory worker/queue; crash-durable recovery of acknowledged work is not provided by the current design. This is a source-level reliability limitation, not a failure reproduced during this live run.

## E. End-to-end trace evidence

No instrument-level trace could be completed. The packet counter is aggregate and does not identify a contract or expose quote fields.

| Instrument / evidence | Kite packet | S1 normalized | Kafka | S2 consumed | Greeks | DB | Redis | Published |
|---|---|---|---|---|---|---|---|---|
| Aggregate `INDEX_QUOTE` counter (55 decoded packets) | PARTIAL — count/type only; no payload or token | FAIL — 0 passed quality | FAIL — normalized topic ends at 0 | BLOCKED — no records | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED |
| NIFTY / BANKNIFTY / VIX individual ticks | NOT VERIFIED | NOT VERIFIED | NOT VERIFIED | NOT VERIFIED | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED |
| Options and futures | NOT TESTED — no such active subscriptions | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED | NOT TESTED |

## F. Test classifications

| Area | Result | Evidence |
|---|---|---|
| Manual Kite authentication and provider status | PASS | Existing status API reported ACTIVE and healthy. |
| NSE market session | PASS | Current status reported REGULAR_TRADING; test time was within 09:15–15:30 IST. |
| WebSocket connection | PARTIAL | Connected with recent heartbeat; connection counters alone do not prove market tick content. |
| Kite packet decoding | PARTIAL | 55 `INDEX_QUOTE` packets counted; no field-level sample or instrument identity available. |
| Service 1 normalization and quality | FAIL | Zero quality-passed ticks. |
| Service 1 Kafka publishing | FAIL | Zero successful publications; normalized topic offsets remained zero. |
| Service 2 actual tick consumption | BLOCKED | No normalized records existed for consumption. |
| Automatic analytics trigger / pricing / IV / Greeks | BLOCKED | No live input; no live calculation was produced. |
| PostgreSQL / Redis / outbox / analytics Kafka | NOT TESTED end-to-end | Relevant stores were empty; no actual analytics output existed to trace. |
| Live candles and 10–15-minute stability / latency | NOT TESTED | Initial live sample failed before expansion or performance observation. |
| Historical candle API | PARTIAL — historical only | Read-only coverage returned 60 historical 1m candles for NIFTY token 256265 on 2026-11-09; a bounded Nov 11 query returned an empty list. No backfill was initiated. |
| Unit/integration tests | Separate prior evidence | A prior package run reported 69 passed, 0 failures/errors, 1 skipped. It is not live-market evidence and was not rerun for this report. |
| Synthetic runtime tests | NOT RUN | No synthetic events were generated. |

Negative-routing tests, pricing recomputation, timestamp consistency, quote-depth freshness, and live persistence ordering were not attempted because no instrument-level live event reached Service 2.

## G. Defect and risk register

| Severity | Service / module | Evidence and impact | Reproduction / suggested action | Blocks Service 3? |
|---|---|---|---|---|
| HIGH | Service 1 — subscription reconciliation; `JdbcSubscriptionRepository.java:125` | Reconciliation repeatedly unsubscribes four tokens and then throws `NullPointerException` on null `currentMode()`. No quality-passed tick or normalized Kafka record was observed during the live check. This blocks dependable live market-data flow. | During an authenticated regular session, observe the 30-second reconciliation cycle and its `Add: 3, Remove: 4` plan; logs show the null-mode exception. Fix null-mode handling and ensure subscription state is persisted/validated before destructive broker changes; retest only after approval. | YES |
| MEDIUM | Service 1 — instrument master / expiry discovery | Active master dated 2026-11-08 exposed 294 NIFTY derivative rows with expiry 2026-11-09 on 2026-11-11; expiry discovery returned that past date. Expired candidates could be exposed to consumers if callers do not filter them. | Refresh/validate the active master and enforce a current-expiry filter in discovery/selection; verify exchange contract eligibility before subscribing. | YES for derivatives using this discovery path |
| MEDIUM (diagnostic limitation; root cause unresolved) | Service 1 — Actuator health | `/actuator/health` returned 503 / DOWN while the connectivity API showed a connected socket; readiness/liveness and contributor paths returned 404, so the failing health contributor could not be identified. Operational readiness cannot be distinguished from subsystem health using these endpoints. | Expose a safe health breakdown and explicit readiness/liveness groups; then determine whether the DOWN result is expected or a health wiring fault. No configuration was changed here. | YES until readiness can be established reliably |
| MEDIUM (known design limitation) | Service 2 — `AnalyticsTriggerCoordinator` | Work scheduling is in-memory; process loss can lose already acknowledged queued work. This was not exercised during the live run. | Add durable work recovery or explicitly constrain guarantees and verify recovery semantics before production use. | YES for production-grade crash recovery requirements |

## H. Production readiness

1. **Service 1 live-data readiness: NOT READY.** Kite authentication and WebSocket connectivity succeeded, but the recurring subscription reconciliation exception and zero normalized/published ticks prevent a live-data readiness claim.
2. **Service 2 live-analytics readiness: NOT LIVE-VERIFIED.** The application and dependencies were healthy and instruments loaded, but no live tick reached analytics; pricing and Greeks were not produced.
3. **Service 1-to-Service 2 integration readiness: NOT READY.** Kafka topics had no normalized tick records, so actual cross-service consumption and processing were not verified.
4. **Historical data readiness: PARTIAL.** A bounded historical API query returned 60 stored candles; no large backfill was run, and Service 2 realized-volatility loading was not demonstrated with this live run.
5. **Overall readiness for Service 3: NOT READY.** Do not treat connected containers, a connected WebSocket, or prior unit tests as evidence of a production-ready live pipeline. Resolve the Service 1 reconciliation failure and health/readiness ambiguity, refresh/filter expired instruments, then repeat a bounded instrument-level trace through Kafka, Service 2, persistence, Redis, and publication before proceeding.

## Remediation addendum — 2026-11-11

The observation above is historical and predates the source changes summarized here. No application container was rebuilt or restarted, and no new live-market observation was made. Do not interpret the earlier failed live sample as a post-fix runtime result.

### Evidence-based findings and disposition

| Finding | Classification | Evidence and impact | Disposition / remaining risk |
|---|---|---|---|
| S1 reconciliation null-mode exception | Confirmed defect | `PENDING_ADD` legitimately has a null `currentMode`, but the JDBC upsert dereferenced `.name()`; this stopped reconciliation and made intended additions unreliable. | Persistence now stores SQL NULL and reconciliation retries unknown-mode records as additions. No schema/data repair was justified because the lifecycle and schema permit this state and existing active records did not require repair. Needs post-deployment confirmation during a live session. |
| S1 socket health wiring | Confirmed defect | Health update methods for connection and frame activity had no callers, so health could not reflect actual socket lifecycle. | Wired connection/frame callbacks and added separate frame, quality-passed-tick, active-subscription, and reconciliation metrics. These metrics have not been sampled after deployment; a connected socket remains insufficient evidence of market-data flow. |
| S2 `app`/`postgres` DNS failures | Historical/transient incident; no Compose hostname mismatch found | Compose defines `app`, `postgres`, `kafka`, and `redis` on the expected shared network; later startup succeeded and loaded all 3,308 instruments. Earlier context startup failed while dependencies were unavailable, including Flyway's PostgreSQL connection. | Added bounded Flyway connection retries, retrying master bootstrap, and readiness gates. Recovery after a new outage has not been runtime-tested. |
| Incomplete S2 instrument catalog risk | Confirmed source-level correctness risk | Required expiry/chain failures could previously become empty results, while fallback data could obscure missing CE/PE coverage. | Required endpoint failures now propagate and activation requires non-expired CE and PE coverage for configured underlyings. Runtime failure/recovery remains unverified. |
| Kafka duplicate registration/rebalances | Requires runtime verification | Current Compose specifies one persistent KRaft broker; historical duplicate-registration messages do not prove simultaneous broker processes. Configured consumer concurrency remains 13 (3 tick + 8 candle + 2 system), matching listener setup. | No broker/storage/concurrency changes were justified. Cause of historical broker messages and post-change membership stability remain unresolved. |

### Verification after remediation

- **S1 unit/regression tests:** complete suite ran 51 tests; 50 passed and the single context-load test errored because the configured PostgreSQL user `market_user` failed password authentication. Rerunning the suite without that database-bound test passed 50/50. This is blocked external database configuration, not a passing context/integration test.
- **S2 tests:** 78 total, 77 passed, 0 failures, 0 errors, 1 skipped. The skip is the live Service 1 historical-candle integration test.
- **Synthetic Kafka integration:** 1 passed with an embedded test broker and isolated test topic. It exercised producing a Service 1-shaped envelope, the real S2 consumer/deserializer/deduplication/tick-handler paths, and the real bounded trigger coordinator. Market-state mutation and `OptionAnalyticsProcessingService` were mocked; the test verified trigger scheduling invoked that processing boundary. It did not execute calculation results, pricing/Greeks, persistence, Redis, outbox, or analytics-topic publication.
- **Actual end-to-end synthetic event:** NOT VERIFIED. Earlier synthetic pricing/publication tests documented in the implementation status are separate and do not establish that one input event traversed the complete S1-to-S2 path.
- **Actual Kite live-market event:** NOT VERIFIED after remediation. The historical live run recorded zero quality-passed ticks and zero normalized-topic offsets before these fixes. No new live event, subscription reconciliation cycle, or post-fix runtime metric was observed.
- **Deployment/runtime:** No containers were rebuilt or restarted. Production database, Redis, Kafka topics/offsets, volumes, and market data were untouched.

### Updated readiness

S1 reconciliation and observability defects have source fixes and regression coverage, but **S1 live readiness is not yet demonstrated**. S2 now has bounded startup/bootstrap retry and stricter catalog readiness, but **post-change dependency recovery and runtime readiness are not yet demonstrated**. Kafka configuration remains unchanged; broker lifecycle cause is unknown. The complete S1 → Kafka → S2 analytics/persistence/publication flow remains **NOT VERIFIED**, and live-market-only checks remain outstanding.

Exact non-destructive, application-only rebuild/restart commands and post-rollout checks are recorded in `SERVICE-2-IMPLEMENTATION-STATUS.md` under “Runtime and deployment state.” S1 recreation interrupts Kite streaming and requires reconnect/resubscription; S2 recreation causes a consumer rebalance. Neither was performed as part of this verification.

## Supplemental verification — 2026-11-11

This addendum preserves the historical live-market failure above. No application deployment or new live-market observation occurred. The current source was tested separately using isolated test infrastructure.

### New finding and fix

The S1 readiness group named `kafka`, but Spring had no top-level health contributor with that name; the actual custom indicator is exposed inside `marketDataHealth` as `kafka-egress`. The isolated S1 application context failed with `NoSuchHealthContributorException` before the correction. The readiness group now contains `readinessState`, `db`, `redis`, and `marketDataHealth`. The updated source starts successfully in the isolated context test, but deployed readiness/liveness HTTP responses remain unverified until an approved rollout.

The original S1 context test also attempted to start through Testcontainers, whose Java Docker client could not use the available Docker Desktop named pipe. It now requires an explicit isolated-infrastructure opt-in and explicit test-only PostgreSQL/Redis connection properties. The successful suite used disposable TimescaleDB and Redis containers bound to random loopback ports; they were stopped after testing. No production service or data namespace was used.

### Test results

| Service/test | Total | Passed | Failed | Errors | Skipped | Blocked |
|---|---:|---:|---:|---:|---:|---:|
| S1 complete Maven suite | 52 | 52 | 0 | 0 | 0 | 0 |
| S2 complete Maven suite | 78 | 77 | 0 | 0 | 1 | 0 |
| S2 embedded Kafka integration | Included in S2 | 1 | 0 | 0 | 0 | 0 |
| Complete synthetic S1 → S2 analytics E2E | — | — | — | — | — | NOT RUN |
| Actual post-fix live-market trace | — | — | — | — | — | NOT RUN |

The single S2 skip requires live Service 1 historical-candle access. The embedded Kafka test uses real S2 consumer/deserializer/deduplication/tick-handler/trigger-coordinator paths but mocks market-state mutation and `OptionAnalyticsProcessingService`; it does not verify actual pricing, IV, Greeks, database, Redis, outbox, or analytics-topic output.

### End-to-end stage evidence

| Stage | Result | Evidence |
|---|---|---|
| Kite authentication / WebSocket | NOT VERIFIED after fixes | Historical report only; no post-fix deployment or live observation. |
| S1 normalization and quality | NOT VERIFIED after fixes | Full S1 tests pass, but no post-fix live tick was observed. |
| S1 Kafka input publication | NOT VERIFIED after fixes | No post-fix S1 publication or live topic trace. |
| S2 consumer and event handler | PARTIAL — synthetic isolated Kafka test | Real consumer/deserializer/deduplication/tick-handler ran in the embedded test broker. |
| Instrument resolution / market-state mutation | NOT VERIFIED end-to-end | Not part of the current embedded Kafka test's asserted full path; market-state mutation was mocked. |
| Analytics trigger | PARTIAL — trigger admission only | Real coordinator was used, but its processing service was mocked. |
| Pricing / IV / Greeks / quality | NOT VERIFIED in one event flow | Separate prior synthetic calculation evidence remains separate from this Kafka test. |
| PostgreSQL / Redis / outbox / output Kafka | NOT VERIFIED in one event flow | No event traversed these stages from the input consumer in this test. |

### Current readiness verdicts

| Area | Verdict | Basis |
|---|---|---|
| S1 source correctness | PARTIALLY READY | Reconciliation null-mode, WebSocket health callback, and readiness contributor fixes have regression coverage; expiry rollover/new-subscription coverage and complete post-fix observability remain outstanding. |
| S1 live-data readiness | NOT VERIFIED | No post-fix deployment or genuine instrument-level live trace. Historical run failed before normalization/publication. |
| S2 source/startup correctness | PARTIALLY READY | Bounded Flyway/bootstrap retries and strict catalog validation are covered by source/unit tests; dependency outage/recovery has not been runtime-tested. |
| Kafka stability | NOT VERIFIED | No post-change broker lifecycle or consumer-group stability observation. |
| Analytics trigger durability | NOT READY for crash-durable processing | Work queue remains in-memory; a crash can lose acknowledged queued work, and startup Redis recovery is best-effort. |
| Synthetic end-to-end readiness | NOT VERIFIED | There is no single isolated input event verified through actual calculation, persistence, cache, outbox, and output topic. |
| Actual live-market readiness | NOT VERIFIED | No post-fix live trace. |
| Overall readiness for Service 3 | NOT READY | Full synthetic E2E, post-fix live trace, and crash-durable trigger semantics remain unresolved. |

No containers were rebuilt or restarted. S1 recreation still interrupts Kite streaming; S2 recreation still causes consumer rebalances. Any deployment requires presenting the final impact/plan and obtaining approval before execution.

## Service 1 ATM trigger investigation — 2026-11-11

This addendum records a focused investigation of whether valid index ticks reach the existing dynamic ATM selector. It preserves the historical observations above. No production service was restarted or deployed.

### Source path and confirmed defect

The source path is WebSocket binary frame → ingestion ring buffer/worker → `KiteMarketDataAdapter.routeRawPacket` → `NormalizationPipelineListener.onRawQuotePacketDecoded` → `MarketDataNormalizationServiceImpl.normalizeAndRoute` → quality validation. Before this change, the strategy spot update happened only in `RedisQuoteCacheWriter.updateQuoteCache`, reached through `PersistenceEventListener.onNormalizedMarketEvent` after the call to publish to Kafka. Consequently:

- Invalid normalization, quality-rejected/duplicate ticks, and unknown or malformed packets correctly do not update ATM state.
- A synchronous exception while setting up Kafka publication could prevent the later persistence event and therefore prevent ATM spot update, even after quality passed. Asynchronous Kafka failure did not synchronously block the later event.
- Database success did not gate the ATM update: the quote cache writer updated strategy state before `MarketDataPersistenceWriter.bufferTickForPersistence`. Redis writes were asynchronous after the in-memory strategy update.
- ATM selection is not executed for every tick. A valid index tick updates the latest in-memory spot; `SubscriptionLifecycleManager` invokes `SubscriptionServiceImpl.executeReconciliation` every 30 seconds, which calls `DynamicAtmOptionStrategy.resolveTargets` in the configured LEGACY selection mode. The next reconciliation computes and dispatches changed targets.

The confirmed synchronous Kafka-ordering dependency is fixed in source: after quality acceptance, `MarketDataNormalizationServiceImpl` now calls `DynamicAtmOptionStrategy.updateSpotPriceFromTick` before candle processing, Kafka publication, or persistence-event dispatch. The redundant strategy update was removed from `RedisQuoteCacheWriter`. The quality gate remains authoritative; rejected ticks do not update the strategy.

Relevant S1 source references: `WebSocketFrameListener.java:71-81`, `IngestionWorker.java:55-62`, `KiteMarketDataAdapter.java:21-24`, `NormalizationPipelineListener.java:16-19`, `MarketDataNormalizationServiceImpl.java:88-116`, `DynamicAtmOptionStrategy.java:40-120`, `SubscriptionServiceImpl.java:95-105,188-198`, and `SubscriptionLifecycleManager.java:45-64`. Additional implementation and test details are in `SERVICE-1-IMPLEMENTATION-STATUS.md` in the Service 1 project.

### Reconnect, missing ticks, and expiry/rollover

- Reconnect source handling dispatches replay of active, `PENDING_ADD`, and `DISPATCHED` subscriptions after successful connection; unit coverage passes. No live reconnect was performed.
- If index ticks stop, `DynamicAtmOptionStrategy` retains the last in-memory spot indefinitely; it does not have a freshness timestamp. After process restart, no ATM options are selected until an accepted index tick arrives. No stale-spot expiry behavior was added.
- A fresh spot changes the desired nearest-strike CE/PE targets at the next existing reconciliation cycle. Strategy target rollover is covered by a unit test; live subscription rollover is not verified.
- The runtime expiry API still exposes NIFTY expiry `2026-11-09`, but the source strategy filters earlier-than-today dates. The runtime listed `2026-11-17` as next NIFTY expiry and `2026-11-23` as next BANKNIFTY expiry. Since no option target was selected in runtime, these are candidates only, not selected live contracts.

### Runtime snapshot and verdict

Read-only inspection at approximately 11:42 IST showed S1 WebSocket `CONNECTED`, 2,396 frames, 8,129 bytes, 0 reconnects, and a recent heartbeat. The local subscription API showed only four full-mode benchmark records (NIFTY 50 token `256265`, NIFTY BANK `260105`, NIFTY FIN SERVICE `257801`, INDIA VIX `264969`); there were no options. The active runtime master was version 1 (activated 2026-11-08, 121,085 instruments, 97,517 derivatives). These are transport/local-state observations, not proof of broker acceptance or quote payload delivery.

S1 Actuator values were 55 decoded packets, 0 quality-passed ticks, 0 quarantined ticks, 0 Kafka publication successes, and 0 failures. Every partition of `marketdata.ticks.normalized` had offset 0. Recent live logs repeatedly showed reconciliation planning `Add: 3, Remove: 4`, followed by the old null-`currentMode().name()` NPE. The runtime therefore has not received the source fix; its connected WebSocket and subscription rows do not establish active market-data ingestion. No instrument-level quote, price, exchange timestamp, database row, option token, or live Kafka event was available.

The isolated S1 full Maven suite passed **52/52** tests; the targeted ATM/normalization/reconciler/reconnect tests passed **8/8**. Those results verify source behavior only. Current classification:

| Item | Result |
|---|---|
| Source trace from WebSocket callback through normalization | SOURCE VERIFIED |
| ATM spot update independent of Kafka/DB success after quality acceptance | TEST VERIFIED |
| CE/PE target selection, expired-expiry filtering, test-fixture rollover | TEST VERIFIED |
| Runtime WebSocket transport connected | LIVE RUNTIME VERIFIED — transport only |
| Runtime index quote identity and accepted normalized tick | NOT VERIFIED |
| Live NIFTY/BANKNIFTY ATM option selections and subscriptions | NOT VERIFIED |
| Live persistence and Kafka publication | NOT VERIFIED |
| Ten-minute six-instrument trace and price/timestamp cross-check | NOT VERIFIED |

No deployment was made. Recreating S1 interrupts Kite streaming and requires reconnect/resubscription; the user’s approval is required before any deployment or restart. The Service 1 status report records the full evidence and blockers.

## Production execution update — 2026-11-11 12:17 IST

This update supersedes earlier runtime snapshots only where a newer read-only observation is given. Source/build/test evidence is not deployment or live-market evidence.

### Changes and automated verification

S2 trigger work was previously held only in an in-memory executor even though the source Kafka event could be acknowledged. New source now writes/coalesces versioned option-calculation work into the additive PostgreSQL `analytics_trigger_work` table before source-event deduplication/acknowledgment. A periodic recovery loop validates the current instrument-master identity, submits eligible work, retains unavailable/rejected work with bounded retry backoff, and deletes only the exact source event that completed successfully. Stale master identities are recorded as `OBSOLETE`. This is durable at-least-once scheduling source/test evidence; a process-crash test in a deployed runtime has not been performed, and the architecture still assumes one S2 replica (no distributed claim/lease).

| Verification | Result |
|---|---|
| S1 complete Maven suite using disposable loopback PostgreSQL/Redis | **TEST VERIFIED:** 53 passed, 0 failed/errors/skipped. |
| S2 clean complete Maven suite | **TEST VERIFIED:** 80 total, 77 passed, 0 failed/errors, 3 skipped. Skips are one live-candle integration and two opt-in PostgreSQL repository tests. |
| S2 durable queue repository/migration on disposable PostgreSQL | **TEST VERIFIED:** 2 passed, 0 failed/errors/skipped; exercised coalescing, completion guard, retry deferral, retry release by a newer tick, and obsolete status. The disposable DB was stopped. |
| Complete real-component S1→Kafka→S2→calculation→DB/Redis/outbox→output-Kafka synthetic E2E | **NOT VERIFIED.** Existing embedded-Kafka test still mocks market-state mutation and `OptionAnalyticsProcessingService`. |

### Current read-only runtime and image evidence

- S1 still runs image `d05eddd6…`; the corrected candidate image `43c769d1…` was built successfully but not deployed. The authenticated subscription API returns four local benchmark records only: NIFTY 50 `256265`, NIFTY BANK `260105`, NIFTY FIN SERVICE `257801`, and INDIA VIX `264969`, all `DISPATCHED`/FULL. No option record is present.
- S1 `/actuator/health` is HTTP 503; readiness and liveness endpoints are HTTP 404. Recent logs continue to show `Add: 3, Remove: 4`, an unsubscribe for four tokens, then the null `currentMode().name()` NPE. The runtime has not received the source fix.
- Kafka is a one-node KRaft cluster (node/leader 1, one voter); internal clients must use `kafka:29092`, and host clients use `localhost:9092`. `marketdata.ticks.normalized` exists with 16 partitions. The active S2 consumer group currently has three S2 members across those partitions, but all 16 partition log-end offsets remain 0. No actual normalized tick is available.
- S2 readiness is UP with DB and Redis UP. The currently running image `9e18e9d3…` differs from the corrected built candidate `3c411367…`. Neither application image was deployed.
- Broker logs show a consumer-group rebalance during initial listener registration and temporary console-consumer group joins/leaves; the current S2 group is active. No topic, offsets, broker configuration, volume, production record, or service configuration was changed.

The S2 Compose build initially could not resolve the required `REDIS_PASSWORD` from the S2 `.env` alone. The image was built directly from the existing Dockerfile without runtime environment interpolation, and read-only Compose validation succeeded when both existing environment files were supplied. No credential values were emitted.

### Status and approval boundary

Actual live index identity/quality acceptance, ATM target/option broker acceptance, option ticks, S1 DB/Kafka publication, S2 consumption of actual S1 events, analytics output, and ten-minute live stability are still **NOT VERIFIED**. Current S1 reconciliation and health state are **FAIL** at runtime. No production service was restarted or deployed.

Application-only rollout requires approval. Safest order is: recreate S2 first (causes a short consumer-group rebalance and applies only additive Flyway migration V4), confirm readiness, then recreate S1 (interrupts the Kite WebSocket and forces reconnect/resubscription). Do not restart Kafka, PostgreSQL, or Redis, and do not reset offsets or volumes. After approval, immediately check S1 readiness/reconciliation, then actual index and ATM option ticks, normalized Kafka records, S2 consumption and analytics persistence/publication; continue the required ten-minute observation only while the NSE session is open.

## Clock correction status — 2026-11-11 09:45 UTC

The S1 clock/timestamp correction passed the focused regression command and the full Maven suite (59 tests, 0 failures, 0 errors, 1 skipped), and candidate image `sha256:fbe0a8f05d52eee5ba9345d99e625b8d89a195a6267e0897ac3499333bce5c91` built successfully. It remains undeployed pending approval for an S1 application-only restart.

Read-only runtime check: S1 readiness returned HTTP 503 and liveness returned UP. The WebSocket connected gauge was 1 and frame count was 12,634, but the latest frame and quality-passed-tick timestamp was `2026-11-11T09:19:44Z`, approximately 26 minutes before the check. S2 readiness returned HTTP 200/UP. These observations do not verify post-fix live input, ATM rollover, post-fix Kafka records, S2 calculations, persistence, or publication. Complete live E2E and ten-minute stability remain NOT VERIFIED.

A follow-up three-sample check at 15:21 IST, with five seconds between samples, showed no increase in S1 frame count (`12,634`) or quality-passed count (`284,382`); the last-frame timestamp remained unchanged, while connected remained `1` and reconnects remained `0`. No post-fix live event was available to trace into S2.

## Post-close rollout and end-to-end runtime evidence — 2026-11-11 16:08 IST

The approved S1-only application restart completed at 15:38 IST using image `sha256:fbe0a8f05d52eee5ba9345d99e625b8d89a195a6267e0897ac3499333bce5c91`. No dependency containers, volumes, topics, or offsets were changed. After approximately 30 minutes S1 readiness/liveness were UP, WebSocket connected was `1`, last frame was `2026-11-11T10:38:57Z`, quality-passed `6,374`, published `6,625`, publishing failures `0`, reconciliation failures `0`, and active subscriptions `87`. Recent reconciliation plans were stable at `Add: 0, Remove: 0, ModeChanges: 0`.

The active-master ATM targets and normalized packets were:

| Underlying | Expiry | Strike | CE token | PE token | Packet evidence |
|---|---|---:|---:|---:|---|
| NIFTY | 2026-11-17 | 25,300 | 11622914 | 11623170 | Both post-restart Kafka records observed |
| BANKNIFTY | 2026-11-23 | 61,000 | 15957762 | 15958018 | Both post-restart Kafka records observed |

S1 index records were also observed for NIFTY token `256265` and BANKNIFTY token `260105`. The option records were correlated by event ID with S2 persisted source-event IDs. For all four target contracts, PostgreSQL contained valid pricing/IV and Greeks snapshots, Redis held corresponding pricing/Greeks snapshots, all eight outbox records were `PUBLISHED`, and their exact event IDs were present in the two output Kafka topics. S2 readiness was UP and the normalized-topic consumer group had zero lag on all 16 partitions.

This is actual **post-close runtime** E2E evidence, not the requested isolated synthetic E2E and not regular-session live-market proof. Subscription DB records remain `DISPATCHED`/FULL, so no explicit broker-acknowledgement state is claimed; receiving packets for those exact tokens is functional evidence of quote arrival. The regular-session ten-minute observation, complete synthetic E2E, crash-recovery proof, and post-deployment regular-session verification remain NOT VERIFIED.

At 16:19 IST the separately approved S2 quote-state image `sha256:ac0274887fe098a1a5145e1b0a29bc8e5f510aa37e2f00de96daa0f0c4e53eba` was deployed by recreating only the S2 application container. By 16:21 IST S2 readiness was UP and the consumer group had reassigned partitions with zero lag and no offset reset. S1 and its dependencies were not restarted. The new S2 trigger gate has not yet handled a fresh event after this rollout. At the same check, S1 liveness remained UP but readiness was 503 with no recent quality-passed ticks; this was after market hours and does not count as a regular-session verification.

## Live-market retest — 2026-11-13

The current, regular-session runtime evidence and remaining blockers are recorded in [LIVE-MARKET-E2E-TEST-REPORT-2026-11-13.md](LIVE-MARKET-E2E-TEST-REPORT-2026-11-13.md). Unlike the historical Nov 11 sections above, this retest observed actual S1 Kafka ticks, current S2 analytics output, S3 consumption and persistence, and a real feature API stale-data rejection. The overall result remains **PARTIAL / NOT ACCEPTED**: S3 analytics output is materially behind the current S2 tail, its options feature API correctly rejects the stale snapshot, and a single correlated current event was not verified through all stages.
