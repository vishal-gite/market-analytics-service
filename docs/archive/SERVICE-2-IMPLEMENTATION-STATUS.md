# Service 2 implementation checklist

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

Status distinguishes code paths from verified runtime behavior. Flyway V3 is applied to Service 2, and the BSM and Black-76 pricing/IV/Greeks workflows were executed using clearly labelled `TEST_SYNTHETIC` fixtures isolated in a separate PostgreSQL database, Redis logical databases 1-10 and dedicated Kafka topics. The production Service 2 database and Redis DB 0 remain free of synthetic records.

| Module | Implementation and verification state | Implemented source | Remaining work / evidence |
|---|---|---|---|
| 1. Market-data ingestion | IMPLEMENTED; AUTOMATIC TRIGGER PATH VERIFIED BY UNIT TESTS, NOT BY LIVE KAFKA RUNTIME | `ingestion/consumer`, `ingestion/deserializer`, `ingestion/handler`, `ingestion/idempotency`, `analytics/trigger` | Accepted market-state mutations now route active index, option, and futures ticks to the existing calculation service. No live normalized tick has yet been observed completing this automatic path. |
| 2. Instrument registry and metadata | IMPLEMENTED; VERIFIED BY INTEGRATION TEST (prior run) | `instrument/client`, `instrument/registry`, `instrument/resolver`, `instrument/service` | Prior Service 1 bootstrap loaded master version 1 (3,308 instruments, 0 rejected). Versioned-token reuse and future master-version changes remain unverified. |
| 3. Market-state management | PARTIALLY IMPLEMENTED; MODULE TEST COVERAGE MISSING | `marketstate/service`, `marketstate/updater`, `marketstate/store` | Missing OI remains distinct from zero. State update, restart recovery and Redis recovery need focused module tests and live records. |
| 4. Market-data synchronization | SOURCE IMPLEMENTED; UNIT TEST VERIFIED; API RUNTIME VERIFIED | `synchronization/aligner`, `synchronization/freshness`, `synchronization/ordering`, `synchronization/service` | Exact-expiry futures matching is enforced. Freshness is evaluated against the requested valuation time (not merely the newest market timestamp); future-dated observations are now rejected. |
| 5. Option pricing and IV | SOURCE IMPLEMENTED; UNIT TEST VERIFIED; API RUNTIME VERIFIED | `pricing/blackscholes`, `pricing/black76`, `pricing/iv`, `pricing/service`, `publishing/service/OptionAnalyticsProcessingService` | The actual API returned valid NIFTY ATM CE/PE results under BSM and Black-76, NIFTY ITM/OTM CE/PE results under Black-76, and BANKNIFTY ATM CE/PE results under Black-76. Matching exact-expiry synthetic futures were used. Independent pricing, IV and Greeks benchmarks are documented below. |
| 6. Greeks | SOURCE IMPLEMENTED; UNIT TEST VERIFIED; API RUNTIME VERIFIED | `greeks/calculator`, `greeks/service`, `greeks/validation`, `publishing/service/OptionAnalyticsProcessingService` | Greeks were calculated and passed quality validation for both option types under both models; PostgreSQL, Redis, outbox, Kafka publication and consumer deserialization were verified for the generated events. |
| 7. Volatility analytics | PARTIALLY IMPLEMENTED; HISTORICAL REALIZED PATH VERIFIED BY INTEGRATION TEST (prior run) | `volatility/realized`, `volatility/implied`, `volatility/skew`, `volatility/termstructure`, `volatility/regime`, `volatility/service` | Prior test fetched actual Service 1 NIFTY/BANKNIFTY candles and produced finite realized estimates; no OHLC data was used to claim historical IV, Greeks or depth. Volatility-surface IV and Greeks now use the configured BSM/Black-76 model consistently. Quality publication and persistence are not yet wired. |
| 8. Option-chain analytics | PARTIALLY IMPLEMENTED; VERIFIED BY UNIT TEST | `optionchain/builder`, `optionchain/pcr`, `optionchain/openinterest`, `optionchain/maxpain`, `optionchain/service`, `publishing/service/AnalyticsPublicationFacade` | Explicit chain publication runs completeness quality and snapshot/outbox/cache flow; PCR tests cover ratios, bands, positive changes, invalid legs and zero denominators. Pairing/OI-change breadth, payoff units and live chain results remain unverified. |
| 9. Futures analytics | PARTIALLY IMPLEMENTED; VERIFIED BY UNIT TEST; PERSISTENCE/PUBLISH NOT IMPLEMENTED | `futures/basis`, `futures/spread`, `futures/oi`, `futures/service` | Basis/carry have hand-calculated tests. No futures persistence/publish endpoint exists; spread/OI/expiry behavior and live contract metadata remain to be verified. |
| 10. Liquidity analytics | PARTIALLY IMPLEMENTED; VERIFIED BY UNIT TEST | `liquidity/spread`, `liquidity/depth`, `liquidity/freshness`, `liquidity/service`, `publishing/service/AnalyticsPublicationFacade` | Explicit liquidity publication quality-checks and persists/caches/enqueues. Depth fixtures cover imbalance/microprice; real depth is unavailable from historical OHLC and live mapping remains unverified. |
| 11. Data quality | PARTIALLY IMPLEMENTED; VERIFIED BY UNIT TEST AND API RUNTIME | `quality/validator`, `quality/completeness`, `quality/service`, `publishing/model/AnalyticsPublicationPayload` | Pricing quality checks selected-model bounds, expiry/input validity, crossed quotes, and now requires both bid and ask. Invalid pricing prevents its dependent Greeks from being published. Chain and liquidity quality are published. Volatility/futures quality coverage and publication remain incomplete. |
| 12. Persistence and publishing | DATABASE PERSISTENCE VERIFIED; REDIS CACHE VERIFIED; OUTBOX VERIFIED; KAFKA PUBLICATION/CONSUMER VERIFIED | `publishing/persistence`, `publishing/redis`, `publishing/kafka`, `publishing/service`, `db/migration`, `api/controller/AnalyticsController` | V3 is additive and applied to the production Service 2 database. The isolated test database retains 12 pricing rows, 12 Greeks rows and 24 published outbox rows. This includes two pre-fix one-sided-quote results, retained as synthetic test evidence and not present in production. Redis DBs 1, 2 and 9 hold ATM, ITM/OTM and BANKNIFTY calculation envelopes; dedicated test-topic records were consumed and deserialized. |

## Automatic live tick-to-analytics trigger

The normalized tick handler now submits work only after a resolved market-state mutation is accepted and before marking that event processed. It uses authoritative instrument metadata (index underlying, option, futures, other, unknown), filters inactive/expired instruments, and re-resolves token identity/master version on the worker before calculation. The worker calls the existing `OptionAnalyticsProcessingService.processOption`; the manual API, calculations, persistence, Redis, outbox, and Kafka publisher remain the shared implementation paths. Underlying ticks select listed option strikes (no hard-coded strike step), sorted active expiries, then cap the nearest candidates; option ticks select only that token. Futures ticks trigger options only for Black-76 and the exact same underlying/expiry. BSM remains driven by spot/option state. Freshness now rejects future-dated spot, option, depth, and futures observations; stale or mismatched futures are not attached.

| Environment setting | Default | Meaning |
|---|---:|---|
| `ANALYTICS_TRIGGER_ENABLED` | `true` | Master enable switch |
| `ANALYTICS_TRIGGER_UNDERLYING_TICK_ENABLED` / `ANALYTICS_TRIGGER_OPTION_TICK_ENABLED` / `ANALYTICS_TRIGGER_FUTURES_TICK_ENABLED` | `true` each | Per-category routing switches |
| `ANALYTICS_TRIGGER_STARTUP_RECOVERY_ENABLED` | `true` | Requeue eligible contracts from recovered fresh Redis market state |
| `ANALYTICS_TRIGGER_MAX_CONTRACTS_PER_UNDERLYING` | `100` | Cap selected contracts per underlying tick |
| `ANALYTICS_TRIGGER_EXPIRY_COUNT` | `1` | Number of nearest non-expired expiries; `0` selects all |
| `ANALYTICS_TRIGGER_STRIKE_COUNT_EACH_SIDE` | `0` | `0` considers all listed strikes before cap; otherwise select ATM plus this many listed strikes below and above |
| `ANALYTICS_TRIGGER_WORKER_CONCURRENCY` | `4` | Fixed worker count |
| `ANALYTICS_TRIGGER_QUEUE_CAPACITY` | `1000` | Bounded queued-task capacity |
| `ANALYTICS_TRIGGER_MINIMUM_INTERVAL_MS` | `100` | Per-contract minimum interval between worker starts |
| `ANALYTICS_TRIGGER_MAX_RETRIES` / `ANALYTICS_TRIGGER_RETRY_DELAY_MS` | `2` / `250` | Bounded in-process retries for thrown processing failures |
| `ANALYTICS_TRIGGER_SHUTDOWN_TIMEOUT_MS` | `10000` | Grace period before worker interruption |

Pending work is coalesced by token plus master-version/derivative identity, retaining the newest source market timestamp; a newer tick arriving during a calculation is processed after the current calculation. Outstanding-task admission is capped to an equal share of queue capacity per active derivative underlying, so a busy underlying cannot consume the entire pending-work budget. Workers are bounded and `/actuator/metrics` exposes queue depth, active calculations, trigger outcomes, and calculation duration. Redis analytics latest-value updates use an atomic timestamp comparison so an older snapshot cannot replace a newer cached snapshot. Historical database/outbox events remain idempotent under the existing deterministic event identity.

Operational limits: the scheduler is process-local and intended for one Service 2 replica; it does not provide distributed locking or durable queue semantics. A full queue throws before the source event is marked processed, so the existing `MANUAL_IMMEDIATE` consumer does not acknowledge it; the existing bounded Kafka retry handler ultimately routes exhausted payloads to its configured ingestion DLQ. Some contracts in a multi-contract selection may already have been enqueued before saturation; retry coalesces those and resumes remaining admission. A process restart loses acknowledged in-memory tasks; startup recovery is best-effort and requires fresh recovered Redis state. Redis market-state mirror write failures are logged/swallowed by the existing store, so a tick may be acknowledged with only process-local state. Worker calculation failures are retried up to the configured count; rejected/unavailable results are logged and require a subsequent tick/recovery rather than being held indefinitely. PostgreSQL/outbox transaction failures follow the existing processing path; Redis analytics writes remain best-effort; Kafka publication is retried by the existing outbox publisher. Exactly-once processing is not claimed. A multi-replica deployment needs a durable/distributed scheduling design before scaling out.

**Verification for this change:** Java compilation and the full Maven suite passed: 46 tests across 25 test classes, 0 failures, 0 errors, 1 skipped live-only test. Focused new tests cover tick-handler trigger admission before deduplication, authoritative index classification, and rejection of future-dated observations. Automatic Kafka-to-publication behavior has not been runtime-tested in this task, and no new container, shared broker, Service 1, or production market-state data was modified.

## Executed verification

| Verification level | Result and execution evidence |
|---|---|
| SOURCE IMPLEMENTED | `POST /api/v1/analytics/options/{token}/process` uses the primary option state in its synchronized single-option snapshot. The aligner freshness defect was fixed so spot, option and depth age are evaluated at the requested valuation time. Missing/stale inputs and one-sided option quotes return HTTP 422 with quality diagnostics. |
| UNIT TEST VERIFIED | `.\mvnw.cmd -q test package`: 43 tests across 22 test classes, 0 failures, 0 errors, 1 skipped live-only Service 1 integration test. Maven package and Docker image build succeeded. |
| API RUNTIME VERIFIED | Isolated requests returned HTTP 200 with `SYNCHRONIZED_VALID` and `VALID` pricing/Greeks for NIFTY ATM CE/PE under BSM and Black-76, NIFTY ITM/OTM CE/PE under Black-76, and BANKNIFTY ATM CE/PE under Black-76. Crossed quotes, missing bid, missing ask, zero premium, expired option, stale quote, missing exact-expiry futures, invalid underlying spot, and missing instrument state returned HTTP 422. Missing sides carry `MISSING_OPTION_BID_OR_ASK`; unavailable futures and nonpositive spot have specific diagnostics. |
| DATABASE PERSISTENCE VERIFIED | Production Flyway history is V1/V2/V3, all successful; both V3 contract-time indexes exist. Production pricing/Greeks/outbox counts remain zero. Separate `market_analytics_runtime_test` contains 12 pricing rows, 12 Greeks rows and 24 outbox rows; all outbox rows are `PUBLISHED` with one attempt. Two rows of each snapshot type and four outbox events are retained from the pre-fix one-sided-quote test. |
| REDIS CACHE VERIFIED | Production Redis DB 0 was not seeded. Isolated Redis DBs 1, 2 and 9 contain the ATM, ITM/OTM and BANKNIFTY pricing/Greeks envelopes; DB 2's eight envelopes match `BLACK_76` and `VALID`. Final-image invalid-input requests created no cache entries in DB 10. Post-fix one-sided rejections created no cache entries in DB 7. Pre-fix one-sided cache entries remain only in isolated DB 6. |
| OUTBOX VERIFIED | All 24 calculation-generated rows in the isolated database reached `PUBLISHED` with one attempt. The two pre-fix one-sided requests account for four retained synthetic outbox rows; post-fix one-sided rejections created none. Duplicate ATM requests did not increase row counts. |
| KAFKA PUBLICATION VERIFIED | After explicit approval, only the existing Kafka container was started; no topic, message or offset was deleted/reset. Four dedicated `TEST_SYNTHETIC` topics contain two BSM pricing/Greeks records each and ten Black-76 pricing/Greeks records each. Black-76 includes all four NIFTY ITM/OTM tokens, two pre-fix one-sided test tokens, and both BANKNIFTY ATM tokens. |
| KAFKA CONSUMER VERIFIED | An isolated consumer group deserialized all eight initial calculation-generated events. Additional new groups consumed ten records from each Black-76 topic, including both BANKNIFTY tokens and all four NIFTY ITM/OTM tokens on pricing and Greeks topics. Event IDs, token identity, model, quality and payload were checked. No existing consumer offsets were reset. |
| END-TO-END VERIFIED | Valid NIFTY ATM CE/PE fixtures completed both models, NIFTY ITM/OTM CE/PE fixtures completed Black-76, and BANKNIFTY ATM CE/PE fixtures completed Black-76: synchronized snapshot → pricing/IV → quality → Greeks → isolated PostgreSQL → Redis → transactional outbox → dedicated Kafka topic → consumer deserialization. Post-fix one-sided quotes stop at quality validation and create no downstream records. Infrastructure-failure simulations remain unverified. |

**Isolated fixture:** `TEST_SYNTHETIC_NIFTY_20261229_22000_CE/PE`, underlying 22000, option and underlying quote timestamp synchronized, valid uncrossed one-level books, spot 22000; Black-76 used an exact-expiry synthetic future at 22200. Fixture hashes were in Redis DB 1, snapshots/outbox in `market_analytics_runtime_test`, and events only on `test-synthetic.*` topics. The isolated test runtime allowed 10-minute quote age to account for container startup; the production default remained 5 seconds and separately rejected the old quote at runtime.

**Independent benchmark inputs:** BSM used `S=22000`, `K=22000`, `r=0.065`, `q=0.012`, `T=0.1339034149226281`; Black-76 used `F=22200`, `K=22000`, `r=0.065`, `T=0.13387963378361237`. IV was independently recovered by bisection; pricing used an independent normal CDF; Greeks were checked by central finite differences (spot/forward step 0.1, volatility/rate step 0.0001, time step 0.00001 years). BSM prices used mid premiums 740.325 CE / 549.175 PE; Black-76 used 743.525 CE / 545.265 PE.

| Model / option | Independent repricing | API IV | API delta | API gamma | API theta/day | API vega/1% | API rho/1% |
|---|---:|---:|---:|---:|---:|---:|---:|
| BSM CE | 740.325703 | 0.2065353171 | 0.551498836 | 0.0002374835 | -8.346461023 | 31.78812012 | 15.25514664 |
| BSM PE | 549.175850 | 0.1952642128 | -0.445569936 | 0.0002510792 | -4.825965297 | 31.77388650 | -13.86129804 |
| Black-76 CE | 743.526199 | 0.2000161707 | 0.558773940 | 0.0002403140 | -6.358304487 | 31.71499718 | -0.995428554 |
| Black-76 PE | 545.266177 | 0.2000184074 | -0.432562018 | 0.0002403114 | -6.393684661 | 31.71500212 | -0.729998763 |

Absolute errors against independent repricing/IV/finite differences were respectively: BSM CE price 0.000703, IV 0.000000221, Greeks (delta/gamma/theta/vega/rho) < 0.0000021; BSM PE price 0.000850, IV 0.000000267, Greeks < 0.0000021; Black-76 CE price 0.001200, IV 0.000000378, Greeks < 0.0000016; Black-76 PE price 0.001177, IV 0.000000371, Greeks < 0.0000016. Tolerances used: price 0.002, IV 0.00001, delta 0.00002, gamma 0.00000001, theta 0.00005, vega 0.0001 and rho 0.00001. Price errors are below the 0.05 synthetic quote tick.

**Additional ITM/OTM benchmark:** Black-76 inputs were `F=22200`, `r=0.065`, `T=0.13385259998097412` years; synthetic mid premiums were 1220, 10, 20 and 820. Independent IV used bisection; price and closed-form Greeks used a separate Black-76 implementation. Vega is per 1% IV point, rho per 1 percentage-point rate move, and theta per day.

| Contract | Market price | Independent repricing | API IV | Independent IV | Delta | Gamma | Theta/day | Vega/1% | Rho/1% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ITM CE, K=21000 | 1220 | 1219.999971 | 0.1078449221 | 0.1078449468 | 0.9153736157 | 0.0001628481 | -1.0614293621 | 11.58550886 | -1.633001682 |
| OTM PE, K=21000 | 10 | 9.999992 | 0.0852846605 | 0.0852846737 | -0.0358887620 | 0.0001136895 | -0.5564907124 | 6.396232323 | -0.013385249 |
| OTM CE, K=23000 | 20 | 19.999969 | 0.0684842004 | 0.0684842262 | 0.0799962675 | 0.0002666961 | -0.8409012388 | 12.04869039 | -0.026770478 |
| ITM PE, K=23000 | 820 | 820.000023 | 0.0738307132 | 0.0738306966 | -0.8948839663 | 0.0002843658 | -0.9004612735 | 13.84991603 | -1.097591351 |

Absolute repricing errors were below 0.000032; independent IV errors were below 0.000000026. The closed-form Greek benchmarks matched persisted API values within 0.000000001 at the displayed precision.

**BANKNIFTY ATM benchmark:** Black-76 inputs were `F=48200`, `K=48000`, `r=0.065`, `T=0.133787467370624` years; synthetic mid premiums were 1600 CE and 1200 PE. Vega and rho use the same one-percent conventions as above.

| Contract | Market price | Independent repricing | API IV | Independent IV | Delta | Gamma | Theta/day | Vega/1% | Rho/1% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| BANKNIFTY ATM CE | 1600 | 1599.999969 | 0.2154586910 | 0.2154586955 | 0.5320695280 | 0.0001036740 | -15.03191279 | 69.42942575 | -2.140599436 |
| BANKNIFTY ATM PE | 1200 | 1200.000038 | 0.1863998046 | 0.1863997991 | -0.4581258437 | 0.0001198037 | -13.03375426 | 69.41050814 | -1.605449660 |

Absolute repricing errors were below 0.000039, independent IV errors below 0.000000006, and closed-form Greek errors below 0.000000001 at displayed precision.

During the earlier runtime verification, the then-current Service 2 image was rebuilt and the Service 2 container alone was recreated with `--no-deps`; Service 1, PostgreSQL, Redis and Kafka were not restarted or recreated. That container ran image `sha256:7237ea347db6fc0ef8ab80fa35cf70fbe87f41f44e885fd2182145bae6abe275`. Startup completed, Flyway V1/V2/V3 validated, readiness was UP, the Kafka listener coordinator started, and Service 1 bootstrap loaded 3,308 instruments with 0 rejected. Production Redis had no market state to recover at that restart; the actual production option request accordingly returned HTTP 422 with `No OptionMarketState found for token=11619330`. PostgreSQL remained V1/V2/V3 with zero pricing, Greeks and outbox records. Compose recreated only the `market-analytics` service.

## Remaining verification gaps

- PostgreSQL/Redis/Kafka outage injection, transaction rollback, serialization failure, outbox retry after a genuine failure, and restart recovery with pending events were not simulated. Kafka startup retry was observed when the broker became available.
- A malformed expiry value was not separately injected; the runtime did verify rejection of an expired option. Live-market pricing remains unverified.
- Two one-sided option requests made before the validation fix were published as test data. Their PostgreSQL rows, Redis DB 6 entries and Kafka messages are intentionally retained under the no-delete/no-purge constraint; production records and Redis DB 0 were not affected.
- During that earlier runtime verification, no Service 1 source, business logic, security configuration or database was changed.

## Remaining verification checklist

1. Simulate persistence, Redis, Kafka and serialization failures using isolated infrastructure; verify rollback, retries and pending-outbox recovery.
2. During a market session, independently verify live quote freshness and real-market behavior without mixing synthetic state into production.

## 2026-11-11 production-readiness remediation update

This update records the source investigation and regression checks performed after the live observation above. It does not replace that historical runtime evidence.

| Finding | Classification and evidence | Root cause / impact | Remediation and remaining risk |
|---|---|---|---|
| S1 reconciliation `currentMode()` NPE | Confirmed defect. `PENDING_ADD` records intentionally have no current mode; `JdbcSubscriptionRepository.upsertBatch()` called `.name()` unconditionally. The existing schema permits SQL NULL, and no existing active row was found requiring repair. | A valid pending-add transition failed during persistence, aborting reconciliation and preventing reliable subscription dispatch. | Repository now preserves SQL NULL and reconciliation retries unknown-mode records as additions. Regression tests cover persistence, add/remove/mode-change, disconnected socket, failed dispatch/retry, and repeated cycles. No schema migration or production data repair was justified. Post-deployment reconciliation still needs live observation. |
| S1 WebSocket health evidence | Confirmed instrumentation wiring defect: connection/frame update methods had no callers. | A stale or disconnected stream could not be represented accurately by that indicator; a connected socket still does not prove valid market ticks. | Connection lifecycle and received frames now update health and metrics; quality-passed tick, reconciliation, and active-subscription metrics are separate. No post-fix live health snapshot was taken. |
| S2 `UnknownHostException` for `app`/`postgres` | Historical/transient incident, not a confirmed Compose DNS mismatch. Compose service names (`app`, `postgres`, `kafka`, `redis`) and the shared external network match application hostnames; later startup successfully loaded the instrument master. | S2 started while dependencies were not resolvable/ready; Flyway's database connection failure aborted context startup, while later container restart recovered. | Flyway connection retry is bounded; master bootstrap retries with bounded exponential delay and S2 readiness stays DOWN until a valid master and Kafka listeners are ready. Compose DNS is unchanged. Outage recovery has not been exercised after the source changes. |
| S2 incomplete instrument master | Confirmed source-level correctness risk: required expiry/chain fetch failures could be converted to empty data and a fallback could make an incomplete catalog appear usable. | Incomplete option coverage could be activated and allow downstream analytics to resolve a partial catalog. | Required endpoint failures now propagate; activation requires non-expired CE and PE coverage for configured underlyings. Retry and readiness remain observable. Runtime outage/recovery after this change is unverified. |
| Kafka duplicate broker registration and consumer rebalances | Requires runtime verification. Current Compose defines a single KRaft broker (`node.id=1`) with persistent storage and internal `kafka:29092`; historical duplicate-registration messages do not prove simultaneous brokers. The configured 13 S2 listener threads are exactly 3 tick + 8 candle + 2 system; no evidence justified reducing concurrency. | Historical broker lifecycle cause remains undetermined; current source/configuration does not establish a topology defect. | No Kafka/KRaft changes or concurrency reduction were made. Recheck broker lifecycle and group stability after service rollout; do not reset storage or offsets. |

### Latest test evidence

| Service / level | Result |
|---|---|
| S1 complete Maven suite | 51 tests: 50 passed, 1 error, 0 skipped. The only error is `MarketDataServiceApplicationTests.contextLoads`: PostgreSQL rejected the configured `market_user` password. |
| S1 tests excluding the database-bound context test | 50 passed, 0 failed/errors, 0 skipped. This includes the subscription, WebSocket, and health regressions. |
| S2 complete Maven suite | 78 tests: 77 passed, 0 failed/errors, 1 skipped. The skipped case is the live Service 1 historical-candle integration test. |
| S2 isolated Kafka integration | 1 passed. A Service 1-shaped synthetic envelope was produced to an embedded, isolated test broker/topic, consumed through the real consumer/deserializer/deduplication and tick-handler paths, and admitted by the real bounded trigger coordinator. Market-state mutation and `OptionAnalyticsProcessingService` were mocked; the test verified the coordinator invoked that processing boundary. No production Kafka, database, or Redis namespace was used. |

The Kafka test proves isolated broker transport, event decoding, S2 tick handling, and automatic trigger admission/scheduling. It does **not** prove calculation results (pricing/IV/Greeks), database persistence, Redis, outbox publication, or a complete S1-to-S2 end-to-end event because market-state mutation and the processing service are mocked. Existing isolated downstream pricing/publication evidence above remains separate and must not be combined into an end-to-end claim.

### Changed files

- **S1 source/config:** `pom.xml`, `src/main/java/com/marketdata/subscription/repository/JdbcSubscriptionRepository.java`, `src/main/java/com/marketdata/subscription/manager/SubscriptionReconciler.java`, `src/main/java/com/marketdata/subscription/manager/SubscriptionLifecycleManager.java`, `src/main/java/com/marketdata/connectivity/websocket/WebSocketFrameListener.java`, `src/main/java/com/marketdata/connectivity/websocket/JavaNetKiteWebSocketClient.java`, `src/main/java/com/marketdata/connectivity/manager/WebSocketConnectionManagerImpl.java`, `src/main/java/com/marketdata/observability/health/WebSocketLivenessHealthIndicator.java`, `src/main/java/com/marketdata/quality/metrics/MicrometerQualityMetrics.java`, `src/main/resources/application.yml`.
- **S1 tests:** `src/test/java/com/marketdata/MarketDataServiceApplicationTests.java`, `src/test/java/com/marketdata/subscription/repository/JdbcSubscriptionRepositoryTest.java`, `src/test/java/com/marketdata/subscription/manager/SubscriptionReconcilerTest.java`, `src/test/java/com/marketdata/subscription/service/SubscriptionServiceLifecycleTest.java`, `src/test/java/com/marketdata/connectivity/websocket/WebSocketFrameListenerTest.java`, `src/test/java/com/marketdata/connectivity/manager/WebSocketConnectionManagerTest.java`, `src/test/java/com/marketdata/observability/health/WebSocketLivenessHealthIndicatorTest.java`.
- **S2 source/config:** `src/main/java/com/marketanalytics/instrument/client/MarketDataInstrumentClient.java`, `src/main/java/com/marketanalytics/instrument/client/InstrumentMasterSnapshotClient.java`, `src/main/java/com/marketanalytics/instrument/service/InstrumentRefreshService.java`, new `src/main/java/com/marketanalytics/instrument/service/InstrumentBootstrapRetryPolicy.java`, new `src/main/java/com/marketanalytics/instrument/service/InstrumentMasterHealthIndicator.java`, `src/main/java/com/marketanalytics/ingestion/config/KafkaListenerStartupCoordinator.java`, `src/main/resources/application.yaml`.
- **S2 tests:** `src/test/java/com/marketanalytics/instrument/client/InstrumentMasterSnapshotClientTest.java`, `src/test/java/com/marketanalytics/instrument/service/InstrumentBootstrapRetryPolicyTest.java`, `src/test/java/com/marketanalytics/instrument/service/InstrumentMasterHealthIndicatorTest.java`, `src/test/java/com/marketanalytics/ingestion/config/KafkaListenerStartupCoordinatorTest.java`, new `src/test/java/com/marketanalytics/ingestion/consumer/NormalizedTickKafkaIntegrationTest.java`.
- **Reports:** `SERVICE-2-IMPLEMENTATION-STATUS.md` and `docs/LIVE-END-TO-END-TEST-REPORT.md`.

### Runtime and deployment state

No containers were rebuilt or restarted for this remediation. No production database, Redis DB 0, Kafka topic, offset, or market-data record was modified. The live report below is the pre-remediation observation; no post-fix Kite feed, subscription state, Kafka membership, S2 readiness, or analytics persistence snapshot is available. Actual live-market validation remains outstanding.

Safe rollout, if approved, rebuilds and recreates only each application service; it does not recreate dependencies or delete volumes:

```powershell
Set-Location '<USER_HOME>\Downloads\market-data-service\market-data-service'
docker compose build app
docker compose up -d --no-deps app
docker compose ps app
docker compose logs --since 5m app
curl.exe -fsS http://127.0.0.1:8080/actuator/health/readiness
curl.exe -fsS http://127.0.0.1:8080/actuator/health/liveness

Set-Location '<USER_HOME>\Downloads\market-analytics-service\market-analytics-service'
docker compose build market-analytics
docker compose up -d --no-deps market-analytics
docker compose ps market-analytics
docker compose logs --since 5m market-analytics
curl.exe -fsS http://127.0.0.1:8082/actuator/health/readiness
```

Impact: recreating S1 interrupts Kite streaming and requires reconnect/resubscription; recreating S2 briefly removes its consumer members and causes a rebalance, after which Kafka offsets should resume. Schedule S1 recreation outside a live session unless an approved interruption is acceptable. The listed host ports use Compose defaults and should be adjusted if `APP_PORT` or `ANALYTICS_PORT` is overridden. After rollout, verify S1 quality/publication metrics and reconciliation logs, S2 instrument-master and Kafka readiness, normalized-topic offsets and consumer-group assignments, then trace one real or isolated synthetic event through analytics persistence/cache/outbox before declaring integration ready.

## Supplemental verification — 2026-11-11

The S1 context test was moved off Testcontainers after the Java Docker client could not communicate with this host's Docker Desktop named pipe, despite the Docker CLI working. It now requires an explicit `-Disolated.test.infrastructure=true` opt-in and explicit PostgreSQL/Redis connection properties, preventing accidental fallback to production services. The complete S1 suite was run against temporary, isolated TimescaleDB and Redis containers with loopback-only random ports; both containers were stopped after testing.

| Finding | Classification | Evidence and impact | Disposition / remaining risk |
|---|---|---|---|
| S1 readiness group named a missing `kafka` health contributor | Confirmed configuration defect | The context test failed during Spring startup with `NoSuchHealthContributorException: Included health contributor 'kafka' in group 'readiness' does not exist`. S1 exposes Kafka egress through `marketDataHealth` / `kafka-egress`, not a top-level `kafka` contributor. | Removed the invalid top-level group member; readiness still includes `readinessState`, database, Redis, and `marketDataHealth`. The isolated context now starts. HTTP readiness/liveness response contents have not been verified against a deployed application. |

| Service / test | Total | Passed | Failed | Errors | Skipped | Blocked |
|---|---:|---:|---:|---:|---:|---:|
| S1 full Maven suite with isolated dependencies | 52 | 52 | 0 | 0 | 0 | 0 |
| S2 full Maven suite | 78 | 77 | 0 | 0 | 1 | 0 |
| S2 embedded Kafka integration | Included above | 1 | 0 | 0 | 0 | 0 |
| Complete S1 → S2 analytics synthetic E2E | — | — | — | — | — | NOT RUN |
| Post-fix live-market trace | — | — | — | — | — | NOT RUN |

The S2 skipped test is the live Service 1 historical-candle integration. The embedded Kafka test still mocks market-state mutation and `OptionAnalyticsProcessingService`; it verifies consumer/deserializer/handler/trigger admission only and is not the requested full analytics E2E. No test in this run verified actual trigger-crash recovery, S2 startup through a real dependency outage, or a live market event.

## Execution update — 2026-11-11 12:17 IST

### Implemented S2 durability change

The former in-memory-only trigger queue could lose a trigger after the source Kafka event had been acknowledged. Trigger admission now writes/coalesces versioned work in PostgreSQL before the source event is marked processed. `AnalyticsTriggerCoordinator` polls pending rows, checks the current instrument-master identity before recovery, and only removes a row after successful pricing publication. Unavailable/rejected calculations and exhausted worker retries are durably deferred with bounded exponential delay; a newer tick replaces older work. Obsolete master identities are retained with an explicit `OBSOLETE` state and reason. A DB admission failure still propagates through the tick handler so Kafka does not commit the source offset.

Files changed for this update:

- `src/main/java/com/marketanalytics/analytics/trigger/AnalyticsTriggerCoordinator.java` — persist-before-ack admission, periodic durable recovery, version guard, completion/defer handling.
- `src/main/java/com/marketanalytics/analytics/trigger/AnalyticsTriggerWorkRepository.java` — PostgreSQL queue upsert, read, completion, defer, and obsolete operations.
- `src/main/resources/db/migration/V4__analytics_trigger_work.sql` — additive durable work table and pending-work index.
- `src/main/resources/application.yaml` — 5-second recovery poll configuration.
- `src/test/java/com/marketanalytics/analytics/trigger/AnalyticsTriggerCoordinatorRoutingTest.java`, `AnalyticsTriggerCoordinatorTest.java`, `src/test/java/com/marketanalytics/ingestion/handler/NormalizedTickEventHandlerTest.java`, and `src/test/java/com/marketanalytics/ingestion/consumer/NormalizedTickKafkaIntegrationTest.java` — update coordinator fixtures and verify persistence-before-admission/recovery routing.
- `src/test/java/com/marketanalytics/analytics/trigger/AnalyticsTriggerWorkRepositoryPostgresTest.java` — opt-in PostgreSQL test; requires an explicitly named loopback-only `analytics_trigger_test` database and cannot fall back to production.

### Verification and current runtime

| Check | Result |
|---|---|
| Clean S2 Maven suite | **80 tests: 77 passed, 0 failed, 0 errors, 3 skipped.** One pre-existing live-candle integration and the two opt-in repository tests are skipped unless isolated infrastructure is explicitly supplied. |
| Durable repository against disposable PostgreSQL | **2 passed, 0 failed/errors/skipped.** Verified migration, timestamp-safe coalescing, conditional completion, durable defer, new-tick release, and obsolete state. Disposable DB was stopped afterward. |
| S1 complete Maven suite | **53 passed, 0 failed/errors/skipped** against disposable PostgreSQL/Redis. |
| S2 health/readiness | **LIVE RUNTIME VERIFIED:** readiness UP; DB and Redis UP. |
| Kafka KRaft/listeners | **LIVE RUNTIME VERIFIED:** node/leader ID 1, single voter, internal `kafka:29092`, external `localhost:9092`; 16-partition normalized topic exists. |
| S2 normalized-tick consumer group | **LIVE RUNTIME VERIFIED:** three S2 consumer members currently assigned across the 16 partitions. Log-end offsets are 0 on all partitions; no actual normalized tick is available. |
| S1 runtime | **LIVE RUNTIME VERIFIED:** still old image; four local index benchmark subscriptions only, recurring reconciliation NPE, health 503 and readiness/liveness 404. No options or live output tick evidence. |
| Image build | S1 candidate `sha256:43c769d196ebcec91c054d168c936af3e5a2f05969438cf9e264f2961e8822b5`; S2 candidate `sha256:3c4113676d3e5887150ac9c81197ec1ea8e4cbce1170b73d65d7e25280103f4b`. Both differ from their currently running image IDs. Neither was deployed. |
| Complete synthetic S1→S2 analytics E2E | **NOT VERIFIED.** Existing embedded-Kafka test still mocks market-state mutation and analytics processing. |

Durable work is an at-least-once design: deterministic analytics/outbox identities make repeated processing safe, but exactly-once execution is not claimed. The existing single-S2-replica assumption remains; the new table has no cross-replica lease/claim protocol, so do not scale S2 horizontally without adding distributed claiming. Live recovery after a process crash is not demonstrated yet. No production DB rows, Kafka topics/offsets, volumes, or configuration were changed.

S2 image build used `docker build` because the S2 Compose build initially failed environment interpolation (`REDIS_PASSWORD` is supplied by the existing S1 environment file). Read-only Compose preflight succeeded when both existing env files were supplied; no variable values were printed.

No production container was rebuilt or restarted. Only disposable, application-independent test containers were started and stopped; no production DB, Redis namespace, Kafka topic, offset, or volume was touched. The deployment plan and impact above remain subject to user approval.

## Live clock-skew follow-up — 2026-11-11 09:45 UTC

The latest S1→S2 live trace identified an event-time mismatch: S1 had retained far-future exchange timestamps despite marking them `CLAMPED_SKEW`, and S2's 2-second future-drift guard quarantined those events before market-state mutation. The S1 source correction now clamps those timestamps to ingress time and resynchronizes its monotonic clock anchor after a wall-clock jump. Its focused timestamp regressions and full Maven suite passed (59 tests, 0 failures, 0 errors, 1 skipped), and a candidate image was built, but it has not been deployed.

At approximately 09:45 UTC, S2 readiness was HTTP 200/UP and its running image was `sha256:3c4113676d3e5887150ac9c81197ec1ea8e4cbce1170b73d65d7e25280103f4b`. This does not verify that S2 consumed events after the S1 correction: the running S1 image remains the prior build, its last observed frame/quality-passed tick was approximately 26 minutes old, and current corrected-event consumption, pricing, persistence, and output publication remain NOT VERIFIED. No S2 restart or deployment was performed.

At 15:21 IST, three read-only S1 metric samples five seconds apart showed no new WebSocket frames or quality-passed ticks; the connection gauge remained `1` and reconnect count `0`. Therefore post-fix S2 consumption could not be verified from this runtime, and no claim is made that the clock correction has restored the live pipeline.

## Post-close S1→S2 runtime trace — 2026-11-11 16:08 IST

After the approved S1-only deployment at 15:38 IST, the unchanged S2 container remained ready (HTTP 200 / UP; image `sha256:3c4113676d3e5887150ac9c81197ec1ea8e4cbce1170b73d65d7e25280103f4b`). The `market-analytics-service-v1` group had zero lag on all 16 partitions of `marketdata.ticks.normalized`. Read-only Kafka inspection matched S1 option events to S2 persisted source-event IDs for all four ATM target tokens:

| Underlying / target | Expiry | CE token | PE token |
|---|---|---:|---:|
| NIFTY 25,300 | 2026-11-17 | 11622914 | 11623170 |
| BANKNIFTY 61,000 | 2026-11-23 | 15957762 | 15958018 |

For each token, S2 PostgreSQL pricing and Greeks snapshots were present after restart with `quality_status=VALID`; pricing IVs converged. The eight corresponding analytics outbox events were `PUBLISHED`. Redis contained matching pricing and Greeks snapshots, and all eight event IDs were read from `analytics.instrument.pricing` / `analytics.instrument.greeks` Kafka topics. This verifies a real post-close runtime S1→Kafka→S2→calculation→PostgreSQL/Redis/outbox→output-Kafka trace for the selected ATM options. It is not a synthetic E2E and not regular-session live-market verification.

The S1 exchange timestamps in the correlated input records were at or before ingress, so S2 accepted them without the prior future-drift failure. These samples do not exercise the S1 `CLAMPED_SKEW` branch. S2 was not rebuilt or restarted; no S2 source/image rollout, synthetic isolated E2E, crash-recovery proof, independent math benchmark, or regular-session ten-minute observation is claimed.

## Approved S2 candidate rollout — 2026-11-11 16:21 IST

The user separately approved the S2-only deployment after the S1 runtime trace. Image `sha256:ac0274887fe098a1a5145e1b0a29bc8e5f510aa37e2f00de96daa0f0c4e53eba` (fresh-option-quote trigger gate) now runs in the S2 container, started at `2026-11-11T10:49:31Z`. Only `market-analytics` was recreated; S1 and the Kafka/PostgreSQL/Redis containers retained their prior image IDs and start times. The expected consumer-group rebalance completed, all 16 normalized-tick partitions remained at zero lag with existing offsets, and readiness returned HTTP 200 / UP. Trigger queue depth and active calculations were both zero at the check; no new valid S1 tick had been published since the post-close S1 event batch, so the newly deployed gate has not yet been exercised by a fresh runtime event. The regular-session trigger check remains NOT VERIFIED.

## Timestamp-domain alignment candidate — 2026-11-12

Source inspection confirmed that S1 supplies `systemIngressTimestamp`, nullable `exchangeTimestamp`, and `timestampSource`. Index packets can have `timestampSource=MISSING` and no exchange time; option packets can carry a valid wire exchange time or a `CLAMPED_SKEW` time. S2 previously compared the state accessors' effective timestamps directly; those accessors fell back to the last observation when exchange time was absent and did not retain the source metadata. S2 freshness checks separately evaluate spot, option, and option-depth ages against valuation time.

The S2 candidate now carries timestamp-source metadata from normalized Kafka payload through market state, preserves the original exchange and ingress fields, and compares spot-option timestamps using exchange time only when both sources are reliable. Otherwise it uses the two S1 ingress timestamps only for ingress-comparable domains; event/processing-time pairs without a common domain are rejected as unavailable. The selected comparable domain also determines the synchronized market-as-of timestamp; futures only advance it when using that same comparison domain. The 1,000 ms skew policy and independent freshness, quote-quality, and futures-consistency checks remain in place. Missing ingress timestamps are rejected instead of replaced with `Instant.now()` or an exchange time.

Micrometer counters are emitted under `analytics.synchronization.*` for `timestamp_domain_mismatch`, `genuine_timestamp_skew`, `stale_spot`, `stale_option`, `stale_depth`, `missing_timestamp`, and `future_timestamp`, tagged by underlying. They count evaluated pair/input conditions, not log lines or unique source events. Repetitive automatic-calculation rejection and timestamp-domain diagnostic logs are limited to one per instrument per minute; rejection counters continue incrementing and suppression counters are retained.

S1 negative-volume investigation remains separate and unchanged. `MonotonicVolumeRule` compares volume only with the prior accepted `TickSanityState` for the same instrument token; it does not compare exchange timestamps, determine trading-session resets, or verify instrument identity changes. The state retains a prior exchange timestamp, but the rule does not use it. Without correlating an actual quarantined tick to the prior accepted tick and session/instrument metadata, the observed volume decreases cannot be attributed conclusively to out-of-order delivery, session reset, token reuse, or invalid volume. No S1 change was made.

Targeted timestamp/event-contract tests passed (30 tests), and the complete S2 suite passed (98 tests, 0 failures/errors, 3 skipped) after the final logging and comparison-time changes. The focused timestamp-alignment suite was rerun after adding market-as-of assertions (12 passed). Candidate image `market-analytics-service:timestamp-alignment-candidate` was rebuilt separately from the finalized source tree with image ID `sha256:cd0329822c8d6139c7f6bb693270f4e50ce113db81b1ccc7b6b0d394e3a77f8d`; its Dockerfile copies only `pom.xml` and `src`, and `.dockerignore` excludes `.env`. An isolated, network-disconnected candidate container returned `{"status":"UP"}` from `/actuator/health/liveness`; it was stopped and removed. It has not been deployed. The existing S2 container remained healthy on image `sha256:ac0274887fe098a1a5145e1b0a29bc8e5f510aa37e2f00de96daa0f0c4e53eba`; S1 and shared Kafka, Redis, and PostgreSQL services were not changed. No post-fix live observation has been performed. Deployment and the requested ten-minute NIFTY/BANKNIFTY validation remain pending explicit approval.

## Distributed tracing inspection

Numeric trace propagation and JSON log-file configuration are implemented in
the current source candidate: S2 extracts S1's Kafka trace header, carries the
ID through durable trigger work and outbox retries, and republishes it to S3.
The current full Maven suite passed 104 tests (0 failures, 0 errors, 3 skipped).
Compose configuration validates but no container was restarted or deployed.
There is not yet a demonstrated single S1-to-S2-to-S3 trace, and the V5
trace-column migration was not exercised against a disposable database.
See `LOG-FILE-STORAGE-AND-RETENTION.md` for exact behavior, verification and
remaining limits.

## Functional acceptance - independent IV precision regression

Independent BSM and Black-76 call/put benchmark prices and finite-difference Greeks exposed a solver precision defect: valid premiums with more than four decimal places could not meet the configured residual tolerance because each internal model evaluation was rounded to four decimals. The source solver now uses the existing formulas without intermediate price rounding; externally returned model prices retain their four-decimal rounding. `IndependentOptionBenchmarkTest` checks both prices, implied volatilities and delta, gamma, annual theta, raw vega and raw rho against independently computed normal-CDF and finite-difference values. The offline Maven command `mvnw.cmd -o -q "-Dtest=*,!Service1HistoricalDataIntegrationTest,!AnalyticsTriggerWorkRepositoryPostgresTest" test` passed **97 tests, 0 failures, 0 errors, 0 skipped**; the live-candle and disposable-database classes were excluded. This change is source-only and is not present in the deployed S2 or the earlier timestamp-alignment candidate image. The benchmark confirms mathematical behavior for these isolated inputs, not complete live-market acceptance.
