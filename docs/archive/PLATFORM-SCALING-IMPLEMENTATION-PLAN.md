# Platform Scaling Implementation Plan

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Decision:** proceed with measurement and compatibility design first. Do not deploy Flink, change operational Kafka consumption, alter production schemas, or add Dhan writes in the current phase.

## Engineering progress - Reliability and fault tolerance

Phase B remains **in progress; Phase C has not started**. The following
evidence-based dispositions include this turn's code changes.

| Remaining gap | Classification | Disposition and evidence |
|---|---|---|
| S1 out-of-order tick/candle checkpoint regression | **1 — Code implementation** | Fixed in `CheckpointManagerImpl` and `StreamCheckpoint`: older event timestamps no longer regress the in-memory tick, cumulative fields or candle bucket. Focused ordering/restart tests pass. |
| S1 hard crash between periodic checkpoint writes | **4 — Accepted architectural limitation** | Checkpoint flush is every 10 seconds. A crash can lose the newest in-memory cursor, but restart gap recovery begins at the last durable tick and replays/backfills forward. Recovery completeness depends on the historical provider returning the missing interval; synchronous per-tick checkpoint writes are not justified without measured database/latency impact. |
| S1 checkpoint upsert SQL on PostgreSQL | **2 — Isolated integration testing** | Added `JdbcCheckpointRepositoryPostgresTest` to verify stale SQL writes cannot regress tick/candle progress or cumulative values. It cannot run until Docker is available; current non-DB SQL-shape and restart tests pass. |
| S1 late-candle correction audit/update consistency | **1 — Code implementation** | `CandleCorrectionEngine.handleLateArrivingTick` now wraps the correction audit insert and candle upsert in one transaction. Failure injection through a transaction proxy verifies rollback. A PostgreSQL rollback test is added but could not start without Docker. |
| S2 competing/stale outbox publisher updating a reclaimed claim | **1 — Code implementation** | Claims now return their database `locked_at` lease timestamp; publish/failure updates are fenced by event ID, processing state and that timestamp. A stale claim cannot reset or complete the newer claim; zero-row fences are logged. This reuses the existing column and needs no migration. Unit tests pass; the PostgreSQL stale-owner regression is in the guarded suite. |
| S2 outbox SQL and publish/ack recovery on PostgreSQL | **2 — Isolated integration testing** | Added PostgreSQL coverage for claim/reclaim, failed-send retry, stale-owner fencing and a simulated acknowledged Kafka send followed by process death before DB acknowledgement. It uses a mocked Kafka publisher but real PostgreSQL SQL. Not executed: Docker Desktop's daemon is unavailable (`docker info` failed), and no disposable `analytics_trigger_test` endpoint/credentials were confirmed. Do not connect to the unidentified local PostgreSQL listener. |
| S2 duplicate after Kafka acknowledgement but before durable DB acknowledgement | **4 — Accepted architectural limitation** | Delivery remains at-least-once; recovery can publish the same event ID/payload again. Downstream idempotency is required. Kafka and PostgreSQL are not enlisted in a distributed transaction. |
| S3 poison records, retention and partition recovery | **4 — Accepted architectural limitation** | The record and fetched suffix remain uncommitted; only the affected partition pauses, other assigned partitions continue, and recovery/reassignment replays from Kafka. Retry probes continue indefinitely with capped exponential delay; Kafka retention is the ultimate bound. No DLQ was added because no compatible durable, byte-preserving quarantine/replay contract exists. Offline tests cover exhaustion, healthy-partition progress, durable confirmation, revocation and replay. |
| Cross-service PostgreSQL/Kafka/Redis outage and process-restart behavior | **2 — Isolated integration testing** | S1 has spool/replay paths, S2 its durable outbox, and S3 durable-prefix commits/uncommitted replay. Unit/focused suite tests cover selected failure paths, but coordinated dependency interruption/restart was not run. Docker is unavailable, so isolated service dependencies cannot be started here. Using operational services would require explicit infrastructure approval (**3**) and was not attempted. |
| S3 production serving/cache consistency | **1 — Code implementation** | Kafka-enabled feature queries now read the latest snapshot from the shared PostgreSQL event store instead of the replica-local cache. Production settings now fail closed if Kafka-backed durable serving is disabled. API tests prove a snapshot can be served when the local cache is empty; no schema change was made. |
| S3 multi-replica PostgreSQL serving verification | **2 — Isolated integration testing** | Extended `tests/test_isolated_postgres_acceptance.py` to query through two independent serving instances and PostgreSQL store objects. Syntax validation passes; real database execution remains blocked because no isolated PostgreSQL endpoint or Docker daemon is available. |

### Verification completed

- S1 safe service suite: **101 passed, 0 failed**. Deferred Dhan tests were
  excluded. The three PostgreSQL/Testcontainers classes compile; their probes
  cannot start because Docker is unavailable. Focused checkpoint/correction
  tests: **8 passed**, including the transaction rollback failure injection.
- S2 safe service suite: **114 passed, 0 failed, 1 skipped**. The application
  context suite was excluded to avoid connecting to default localhost services;
  the two PostgreSQL test classes were run separately and skipped by their
  opt-in gates (**7 skipped**). Actual outbox PostgreSQL SQL is therefore not
  verified in this environment.
- S3 full offline suite: **118 passed, 0 failed, 1 skipped**. PostgreSQL
  acceptance was skipped because no isolated database port was supplied.

### Isolated database test procedure

Only run these instructions on a machine with a working Docker daemon. They
create a disposable database bound to loopback, with no volume; use only the
throwaway test credentials shown below. Do not point the tests at any existing
or operational database.

1. Start the isolated S2 database in one PowerShell window:

   ```powershell
   docker run --rm --name phase-b-postgres `
     -e POSTGRES_DB=analytics_trigger_test `
     -e POSTGRES_USER=phaseb_test `
     -e POSTGRES_PASSWORD=<TEST_DB_PASSWORD> `
     -p 127.0.0.1:55432:5432 postgres:16
   ```

2. From the S2 repository, run the guarded SQL and publish/ack recovery tests:

   ```powershell
   .\mvnw.cmd `
     '-Disolated.outbox.repository.test=true' `
     '-Disolated.outbox.repository.jdbc-url=jdbc:postgresql://127.0.0.1:55432/analytics_trigger_test' `
     '-Disolated.outbox.repository.username=phaseb_test' `
     '-Disolated.outbox.repository.password=<TEST_DB_PASSWORD>' `
     '-Disolated.outbox.repository.confirm-disposable=true' `
     '-Disolated.trigger.repository.test=true' `
     '-Disolated.trigger.repository.jdbc-url=jdbc:postgresql://127.0.0.1:55432/analytics_trigger_test' `
     '-Disolated.trigger.repository.username=phaseb_test' `
     '-Disolated.trigger.repository.password=<TEST_DB_PASSWORD>' `
     '-Dtest=AnalyticsOutboxRepositoryPostgresTest,AnalyticsTriggerWorkRepositoryPostgresTest' test
   ```

   The trigger test uses real DDL and clears only its table in this explicitly
   disposable database. V6 SQL fragments in the outbox test are test-only;
   no Flyway migration is run against an existing database.

3. For S1, from its repository, run:

   ```powershell
   .\mvnw.cmd `
     '-Dtest=JdbcCheckpointRepositoryPostgresTest,CandleCorrectionEnginePostgresTest,JdbcTimescaleTickRepositoryIntegrationTest' test
   ```

   Testcontainers starts disposable PostgreSQL instances automatically. The
   checkpoint test checks stale upsert monotonicity; the correction test checks
   that a failed candle update rolls back the audit row. These tests abort
   before container creation when Docker is unavailable.

4. For S3, from its repository, start a fresh disposable PostgreSQL database:

   ```powershell
   docker run --rm --name phase-b-s3-postgres `
     -e POSTGRES_DB=isolated_s3_test `
     -e POSTGRES_USER=isolated_s3_test `
     -e POSTGRES_PASSWORD=<TEST_DB_PASSWORD> `
     -p 127.0.0.1:55433:5432 postgres:16
   ```

   Wait for PostgreSQL to report that it is ready, then run in a second window:

   ```powershell
   $env:S3_ISOLATED_POSTGRES_PORT = '55433'
   $env:S3_ISOLATED_POSTGRES_PASSWORD = <TEST_DB_PASSWORD>
   python -m pytest -q -ra tests\test_isolated_postgres_acceptance.py
   ```

   The test applies `migrations/001_live_feature_storage.sql` only to this new,
   disposable database. It verifies event persistence/replay and queries the
   shared snapshot store through two independent serving instances. Install the
   repository's declared development dependencies first if pytest is missing.

### Latest Phase B verification attempt

- The documented isolated S2 port `55432` has no listener. No isolated/database/
  Kafka environment variables or local `postgres`, `initdb`, or `pg_ctl` binaries
  are available. Docker CLI is installed, but `docker info` confirms that its
  daemon is unavailable. The unknown local port `5432` was not probed or used.
- The S3 acceptance test was collected using the repository virtual environment
  and skipped (**1 skipped**) because `S3_ISOLATED_POSTGRES_PORT` was not
  supplied. The system Python lacks pytest; the repository virtual environment
  has it. The updated S3 test also passes `py_compile`; neither result is
  PostgreSQL integration evidence.
- The existing S2 PostgreSQL recovery test uses a mocked Kafka publisher while
  exercising PostgreSQL SQL. Its Kafka integration test is separate; there is
  no executed combined PostgreSQL/Kafka outage-and-recovery result. Coordinated
  failure verification therefore remains pending alongside the S1/S2/S3
  PostgreSQL checks.
- No PostgreSQL/Kafka/Redis connection, migration, service restart, production
  data access, or operational offset/topic action was performed. Phase B is
  **not complete**; Phase C remains stopped, and Phase A end-to-end tracing
  remains on the backlog.

Phase A's isolated end-to-end S1 → Kafka → S2 → Kafka → S3 trace verification
and S2 durable-context integration remain separate backlog items. No
operational database, Kafka topic/offset, Redis key, service, migration (including
V6), Dhan provider or Phase C work was touched. Phase B is **not complete**
until the isolated database and coordinated recovery evidence is available.

## Phase 0 - Baseline completed

Completed read-only source audit and runtime snapshot. Reports:

- `PLATFORM-DEEP-ARCHITECTURE-AUDIT.md`
- `PLATFORM-DATA-FLOW-AND-EVENT-CONTRACTS.md`
- `POSTGRESQL-TIMESCALEDB-PERFORMANCE-REPORT.md`

No application changes, schema migrations, topic/offset operations, or service restarts were performed.

## Phase 1 - Instrument the existing bottlenecks

**Candidate S3 files:** `app/ingestion/durable_store.py`, `app/ingestion/live_handler.py`, `app/monitoring/`, `app/main.py`.

Measure separate durations/counts for connection open/acquisition, event-key lookup, event insert, latest-snapshot upsert, commit, serialization, handler stages and queue/retry wait. Expose partition lag and oldest-uncommitted age. Preserve current transaction, idempotency, source lineage and durable-prefix commit behavior.

**Candidate S2 files:** `src/main/resources/application.yaml`, `ingestion/config/AnalyticsKafkaConsumerConfig.java`, `publishing/persistence/AnalyticsOutboxRepository.java`, `publishing/service/AnalyticsOutboxPublisher.java`, datasource metrics/config.

Expose pool utilization, query/transaction duration, outbox age/claim/retry/publish latency, Redis errors and consumer lag. Do not log event payloads, tokens, credentials or sensitive market data.

**Candidate S1 files:** `src/main/java/com/marketdata/persistence/writer/AsyncTimescaleBatchWriter.java`, `publishing/kafka/KafkaTickEventPublisher.java`, `candle/correction/CandleCorrectionEngine.java`.

Measure queue occupancy, flush size/duration, spool bytes/failures, send completion/failure, and late-correction coverage. Bound or explicitly justify the process-local L1 quote cache before changing its behavior.

**Acceptance:** stage metrics reconcile to the end-to-end histogram over a fixed replay, without changing formulas, schemas, topics, offsets, or production writes.

## Phase 2 - Controlled PostgreSQL/S3 replay profile

1. Select an approved historical input set whose provenance and source timestamps are known. If only synthetic test fixtures are available, label them synthetic and use them only for capacity mechanics, not correctness or live/historical claims.
2. Replay into an isolated PostgreSQL instance and isolated Kafka namespace/group. Do not use the operational consumer group, operational topics, or production write tables.
3. Measure throughput, lag, p50/p95/p99 by persistence stage, connection count, transaction time, WAL/temp I/O, CPU/RAM, duplicate behavior and output ordering.
4. Change one variable at a time (connection lifecycle/pool, bounded batch size, indexes/query shape) and compare identical input with the same resource limits.
5. Keep rollback as configuration/code rollback; no data deletion or offset reset.

**Acceptance:** no lost logical event, no conflicting snapshot, deterministic replay, bounded connection/memory/queue use, and measured improvement in the targeted stage. Do not claim a database bottleneck until the profile isolates it.

## Phase 3 - Dhan historical provider compatibility gate

**User-approved implementation constraint:** the adapter may be prepared only as disabled-by-default, with timestamp/date-boundary settings required explicitly and provider mappings validated before use. Do not fetch or persist Dhan data, enable the adapter, or deploy it without those settings and mappings.

**S1 implementation locations:** `historical/client/HistoricalDataProvider.java`, `KiteHistoricalClient.java`, `KiteHistoricalClientImpl.java`, `historical/dhan/`, `historical/backfill/BackfillWorker.java`, `BackfillTaskCoordinator.java`, `HistoricalDataServiceImpl.java`, `EodReconciliationService.java`, instrument-master model/migration and `ApplicationProperties.java`.

Before enabling:

1. The disabled adapter and empty migration table now exist. No mapping is seeded. Define and review each canonical identity mapping using exchange, segment, underlying, symbol, instrument type, expiry, strike, option right, lot size, tick size and validity checks; do not map on symbol alone. The official CSV docs do not identify the security-ID column name, so verify it against the actual authorized provider master before loading any mapping.
2. The adapter requires an explicit epoch, unit, timezone, intraday boundary and capped request rate, and its tests cover the documented 1980 epoch and explicit Unix epoch mapping. The OpenAPI schema specifies seconds since 1980 for daily/intraday and Unix seconds for rolling options, while timezone labeling is not given. Official sources conflict on intraday date/datetime format and range depth, and do not state `toDate` inclusivity. Resolve these semantics with provider confirmation or an authorized controlled sample before enabling retrieval. Do not claim arbitrary expired-contract coverage.
3. Keep the provider disabled by default and credentials in environment/secret storage. Do not request or print credentials in code or reports.
4. For documented endpoints, enforce <=90-day intraday and <=30-day rolling-option windows, bounded concurrency/rate limiting, explicit timeout/error mapping, and retry only documented transient conditions.
5. Validate equal-length parallel arrays, finite OHLC, positive price constraints, nonnegative volume/OI where applicable, monotonic timestamps, interval alignment, duplicate bars, and provenance. Fail explicitly on mapping or schema mismatch; do not silently drop/guess.
6. Keep Kite streaming/candle generation unchanged. Persist source provenance and use existing idempotent candle keys; verify the historical-over-live precedence condition and corrections with tests before rollout.
7. Mocked unit/HTTP, mapping collision, epoch/date-boundary, retry/rate-limit, and default-Kite tests are implemented and passed. Before any mapping load or enablement, still review the schema through normal change control and add isolated PostgreSQL integration coverage for mapping persistence.

**Current blocker:** adapter code is present but disabled; no mapping rows exist and V8 is unapplied. Do not enable Dhan requests or normalized writes until timestamp/timezone/boundary semantics and each mapping are independently validated. Arbitrary expired-contract support remains unconfirmed.

## Phase 4 - Flink evaluation, only if Phase 2 justifies it

Keep S2's financial analytics in Java/S2. Candidate Flink scope is only high-volume S3 stream calculation (event-time rolling features), while S3 retains feature catalog/versioning, API/serving, datasets, labels and Parquet.

1. Build an isolated, non-writing replay from the same approved input used for the S3 baseline. Do not add a competing production consumer group or write to shared live tables/Redis.
2. Preserve S1/S2 schemas, IDs, event timestamps, partition/offset lineage, instrument/contract/session identity and catalog versions.
3. Compare every migrated feature value, units, lookback, availability/quality, timestamp and lineage with S3. Test out-of-order, duplicate, late, missing and replayed records.
4. Test bounded state, checkpoints/recovery, backpressure, database outage and restart without claiming exactly-once for external sinks.
5. Require a measurable improvement on the equivalent workload at documented resource limits, with no parity or durability regression. If not achieved, do not migrate.
6. Only after acceptance, prepare a non-writing shadow period, one-writer cutover, rollback path and duplicate-write prevention plan. Keep existing S3 processing until the replacement passes.

**Current decision:** no Flink benchmark has been run and no approved benchmark dataset was established in this audit. High S3 memory use/backlog alone does not establish that Flink is preferable to profiling/resource-bounding the current consumer.

## Phase 5 - Database policies and operational acceptance

- Add no retention, compression, or archive policy until owners document retention/query requirements and a restore/replay plan.
- Assess Timescale chunk/compression settings, index usefulness, outbox growth, event-ledger retention and local Parquet archive only with workload evidence.
- Do not add PgBouncer without connection counts, effective pool settings, transaction/prepared-statement compatibility, and a failure-recovery test.
- Acceptance must include correctness/parity, high-volume isolated ingestion, bounded memory/connections, no lost/duplicated logical events, historical retrieval, backup/restore, Redis rebuild/reconciliation, alerting and rollback.

## Change-control invariants

- No destructive PostgreSQL/Timescale operation, Kafka offset reset, topic deletion/retention reduction, volume deletion, or unapproved restart.
- Kite remains read-only; no order/trading operations.
- Never publish benchmark data to operational topics or write benchmark output to production tables.
- Preserve public API/Kafka contracts unless a compatibility plan is reviewed and versioned.
- Report synthetic, fixture, replay, and provider data distinctly.
- Do not claim production readiness from health endpoints or unit tests alone.
