# PostgreSQL / TimescaleDB Performance Report

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Audit date:** 2026-11-14. Runtime measurements below are read-only snapshots and cumulative counters; they are not a sustained benchmark.

## Executive summary

The current data shows substantial storage and write activity, but it does not isolate a single SQL bottleneck. `market_analytics` holds a large S3 event ledger and S2 outbox; S3's end-to-end persistence histogram averages 21.864 ms, and S3 is close to its memory limit with Kafka backlog. PostgreSQL CPU was about 54-59% during a short sample. Neither evidence nor current SQL instrumentation identifies how much of the S3 persistence interval is connection acquisition, SQL execution, or commit.

**Do not change pool sizes, indexes, retention, compression, or write strategy from these aggregate observations alone.** Profile in isolation first. No database or Redis data was changed.

## Ownership and physical schema

| Database | Logical owner | Principal tables |
|---|---|---|
| `market_data_db` | S1 | `market_ticks`, `market_candles_1m`, correction, instrument/derivative, historical backfill and recovery records |
| `market_analytics` | S2 and S3 | S2 analytics snapshot hypertables, `analytics_outbox`, `analytics_trigger_work`; S3 `feature_engineering_ingested_events`, `feature_engineering_latest_snapshots` |

S1 migrations create hypertables for ticks and 1m candles (`src/main/resources/db/migration/V1__initial_schema.sql:25-42,74-90`). Tick primary key is `(time,instrument_token,tick_id)`; candle key is `(bucket,instrument_token,timeframe)`. Historical provenance uses `LIVE`/`HISTORICAL` data-source values (`V7__historical_candle_provenance.sql:2-23`). Historical upsert has an explicit provenance conflict condition (`historical/repository/JdbcHistoricalBackfillRepository.java:282-303`); preserve and test its precedence when adding a provider.

S2 V1 creates six time-based analytics hypertables; V2 defines outbox/pending indexes; V3 adds provenance and contract/time indexes (`src/main/resources/db/migration/V1__analytics_initial_schema.sql:1-82`, V2, V3). Prices/spreads/max-pain fields use `NUMERIC(12,4)`, strike uses `NUMERIC(18,6)`, and Greeks/IV/volatility/PCR use `DOUBLE PRECISION`. JSON payloads use JSONB.

S3 migration `migrations/001_live_feature_storage.sql:1-38` defines the event ledger with event-key primary key, Kafka coordinates and JSONB payload, plus latest snapshots keyed by snapshot key. Indexed fields include persistence time and `(instrument_token, feature_set)`.

## Current database profile

### Table sizes and write indicators

Observed in `market_analytics`:

| Relation | Approximate size | Tuple/stat observation |
|---|---:|---|
| `feature_engineering_ingested_events` | 1,064 MiB | about 379k live tuples in `pg_stat_user_tables` |
| `analytics_outbox` | 806 MiB | about 335k live, 22,957 dead tuples in table stats |
| populated Greeks chunk | 283 MiB | about 165k live tuples |
| populated pricing chunk | 186 MiB | about 165k live tuples |
| `feature_engineering_latest_snapshots` | 9.4 MiB | about 1,357 live tuples |

Outbox status aggregation showed 335,964 `PUBLISHED` rows at the sample time. Table tuple estimates and status counts are different statistics and should not be treated as exact equal-time totals. `analytics_outbox` had about 330,668 inserts and 661,336 updates in cumulative table stats. The pending index showed 48,832 scans and 567 million tuples read cumulatively; this is a reason to inspect the actual claim query plan, not a basis to drop/rebuild an index.

In `market_data_db`, `market_ticks` had a Timescale chunk around 2.3 GiB with about 2.25 million live tuples. The tick table's current cumulative stats showed heavy primary-key use. No retention deletion was performed.

### Timescale configuration and jobs

- S1: `market_ticks` and `market_candles_1m` report `compression_enabled=true`; two scheduled Timescale jobs were present, both system telemetry/job-history maintenance. No data compression or retention job was present.
- S2: all six analytics hypertables report `compression_enabled=false`; only the same system maintenance jobs were present.
- No migration/source evidence of a retention policy was found in the audited services.

Compression being enabled on the S1 hypertable does not itself establish that chunks are being compressed; no compression policy job was observed. Do not enable compression or retention without update/query and history requirements.

### PostgreSQL settings and counters

Observed settings:

- `max_connections=100`
- `shared_buffers=248,960` 8-kB blocks (about 1.9 GiB)
- `max_wal_size=1 GiB`
- `work_mem=5,188 kB`
- `maintenance_work_mem=996,250 kB`
- `wal_compression=off`
- `track_io_timing=off`
- autovacuum enabled

Database cache-hit counters were 98.53% for `market_data_db` and 99.93% for `market_analytics`. `market_analytics` showed about 102 GiB cumulative temporary-file bytes. These counters have no confirmed reset/window and do not identify the query or workload responsible. PostgreSQL extensions included TimescaleDB 2.31.0 and Toolkit 1.26.0; `pg_stat_statements` was not installed.

Current connections included roughly ten idle application connections per database and one `idle in transaction` session in `market_analytics` at the sample instant. This snapshot does not prove a persistent leak or connection bottleneck. Four cumulative deadlocks were reported for `market_data_db` and zero for `market_analytics`; no statement-level attribution was available. A separate single CPU sample reached 86.6% for PostgreSQL, followed by 54-59% samples; this variability is why the report does not treat the short sample as a sustained utilization measure.

## Write path and observed latency

### S1

- Tick writes use `AsyncTimescaleBatchWriter`, configured for batch size 1,000 / flush interval 1 second (`application.yml:43-46`, `AsyncTimescaleBatchWriter.java:115-199`).
- Database failure spills batches to JSONL; bounded requeue and fail-stop behavior exists if spooling fails.
- S1 Hikari runtime metrics: max 25, 10 idle, 0 active, 0 pending, no timeouts. Cumulative acquisition mean was about 18 microseconds across 380,625 observations.
- These values do not include full SQL/commit time.

### S2

- Snapshot writes use JDBC repositories; publication methods and outbox operations are transactional (`AnalyticsPublicationService.java:38-140`, `AnalyticsOutboxRepository.java:41-126`).
- Outbox claims are batched by `LIMIT`, but Kafka sends are synchronous per message. Source did not establish JDBC batch insertion for snapshot writes.
- `application.yaml` has datasource credentials/URL/driver but no explicit Hikari pool sizing or timeouts. Effective defaults were not independently queried.
- S2 `/actuator/prometheus` returned HTTP 404 in the runtime sample; health was up. This prevents using that endpoint for current pool/SQL latency data.

### S3

- Event ledger insert and latest snapshot upsert share one transaction (`app/ingestion/durable_store.py:106-176`).
- No connection pool was visible; persistence and duplicate lookup open a new connection.
- Prometheus histogram `feature_engineering_postgres_event_persist_duration_seconds`: 121,443 observations, 2,655.211 cumulative seconds, mean 21.864 ms. It is an end-to-end persistence interval and does **not** isolate connection setup, SQL, lock wait, serialization, or commit.
- The same runtime sample showed 154,865 records of Kafka lag on ticks/pricing/Greeks. S3 CPU was 46.8-51.0% and memory 97.8-98.1% of its configured 1 GiB limit in three samples over about 20 seconds.

## What is and is not measured

| Requested dimension | Evidence | Limitation |
|---|---|---|
| Pool acquisition | S1 Hikari histogram and gauges | S2 endpoint unavailable; S3 no pool and no separate connection timer |
| SQL execution / commit | No statement-level instrumentation | `pg_stat_statements` absent; no isolated per-query timing |
| Lock wait / WAL / disk I/O | Aggregate database counters only | `track_io_timing=off`; no query attribution or sustained sample |
| Batch/row throughput | S1 configuration; S3 histogram count | No controlled benchmark with stable input rate and fixed interval |
| Table/index growth | relation sizes and cumulative tuple stats | No time-series delta; tuple counts are estimates |
| Connection saturation | point-in-time connection states and S1 Hikari gauges | Not a sampled time series; one idle transaction is transient until proven otherwise |
| Cache efficiency | cumulative database block hit ratios | No known counter reset/window or query attribution |
| Temporary I/O | `market_analytics` cumulative 102 GiB temp bytes | No responsible query or time window |
| Retention/compression | Timescale hypertable/job views and migrations | No configured data retention/compression policy observed |

## Conclusions and safe next actions

1. Do not add PgBouncer or blindly increase pools. The source and runtime do not show pool exhaustion; S1 acquisition wait is negligible in the measured counters.
2. Add isolated S3 timers around connection acquisition, event-key lookup, insert, snapshot upsert and transaction commit; also record connection-open count, queue wait and retries. The current 21.864 ms aggregate cannot identify the cause requested.
3. Capture a controlled baseline over a fixed workload in an isolated database: rows/s, p50/p95/p99 per stage, connection count, CPU/RAM, Kafka lag, transaction duration, WAL/temp I/O and error/duplicate counts. Do not replay into the operational database or topics.
4. Explain the outbox pending-claim query with `EXPLAIN (ANALYZE, BUFFERS)` on an isolated copy or safely chosen read-only plan where applicable; do not drop/rebuild indexes based on cumulative scan counters.
5. Establish retention and query requirements with the owner before any delete/archive/compress policy. Keep existing data untouched.
6. Evaluate S3 connection pooling or bounded batching only after the stage timers and an equivalent replay establish the current bottleneck. Preserve the PostgreSQL transaction, idempotency keys, ordering and durable-prefix Kafka commits.
