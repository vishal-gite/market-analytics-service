# Platform Deep Architecture Audit

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Status:** the source/runtime audit was read-only. A later, separate Dhan adapter implementation changed S1 source and added an unapplied migration; no runtime database data, Kafka offsets/topics, or running services were changed.

**Audit date:** 2026-11-14.

## Scope and evidence

This audit traced the production paths relevant to live market data, analytics, feature calculation/serving, persistence, Kafka, Redis, and historical candles across:

- **S1:** `<USER_HOME>\Downloads\market-data-service\market-data-service`
- **S2:** `<USER_HOME>\Downloads\market-analytics-service\market-analytics-service` (this workspace)
- **S3:** `<USER_HOME>\workspace\feature-engineering`

Generated and dependency-source directories were excluded. Source, configuration, migrations, tests, and current runtime metadata were reviewed. Findings distinguish source facts from runtime observations and unknowns. This is not a production load test or independent proof of market-data correctness.

## Executive assessment

The platform has a real, working S1 -> Kafka -> S2 -> Kafka -> S3 flow with durable PostgreSQL boundaries, source lineage, and substantial test coverage. It is not yet demonstrated to be production-scale or end-to-end exactly-once. S3 has a large current Kafka backlog and was using 98% of its 1 GiB memory limit; the analytics database has large S3 event-ledger and S2 outbox tables. The current evidence points to areas requiring measurement, not a basis for a blind rewrite.

**No Flink migration is justified yet.** The active S3 consumer is resource-constrained, but its full persistence duration is not separated into connection acquisition, SQL, and commit time. A controlled equivalent-workload comparison has not been run. First profile and benchmark the existing path in isolation.

**Dhan historical integration is not safe to enable yet.** A disabled-by-default adapter and mapping schema have been added after the read-only source audit, but no mappings are seeded and the migration is unapplied. The adapter now explicitly handles the documented 1980 epoch and has targeted mocked tests; no live provider call was made. Official Dhan OpenAPI/docs still disagree on intraday range semantics and do not establish direct retrieval of arbitrary expired contracts. These are data-integrity gates, not implementation details to guess.

## Actual service responsibilities and dependency map

| Service | Actual responsibility and primary path | Durable/read models |
|---|---|---|
| S1 Market Data | Kite WebSocket -> binary parser -> normalization -> quality/dedup/order checks -> in-memory candle aggregation -> Kafka and application events. Historical jobs call the `HistoricalDataProvider` abstraction. | `market_data_db`: ticks, candles, instrument/contract master, corrections, recovery and backfill records. Redis quote cache is best-effort. |
| S2 Analytics | Kafka deserialization/validation -> market state and instrument synchronization -> spot/option alignment and freshness checks -> pricing/IV/Greeks and other analytics -> JDBC, Redis and transactional outbox -> Kafka publisher. | `market_analytics`: analytics snapshots, outbox and trigger-work tables. Redis contains market state and ordered analytics snapshots. |
| S3 Feature Engineering | Kafka contract decoding -> validation/alignment/instrument resolution -> analytics and market feature calculation -> PostgreSQL event ledger/latest snapshot transaction -> process-local serving cache and API. | `market_analytics`: `feature_engineering_ingested_events` and `feature_engineering_latest_snapshots`. Dataset/label services use local Parquet storage. Redis is used for trace-ID allocation, not feature snapshot serving. |

### S1 dependency path

- WebSocket client and adapter: `connectivity/websocket/JavaNetKiteWebSocketClient.java`, `ingestion/adapter/KiteMarketDataAdapter.java`.
- Binary decode and validation: `ingestion/parser/KiteFrameParser.java`, `KiteBinaryPacketDecoder.java:28-99`, `quality/validator/MarketDataQualityValidatorImpl.java:27-62,91-192`.
- Normalize and dispatch: `normalization/service/MarketDataNormalizationServiceImpl.java:76-121`.
- Candle state and derived bars: `candle/aggregator/InMemoryCandleAggregator.java:48-100`, `candle/builder/RollingCandleBuffer.java:33-75`, `candle/aggregator/MultiTimeFrameAggregator.java:23-113`.
- Tick storage buffering/spooling: `persistence/writer/PersistenceEventListener.java:25-35`, `AsyncTimescaleBatchWriter.java:115-199`.
- Historical orchestration: `historical/client/HistoricalDataProvider.java:8-17`, `KiteHistoricalClientImpl.java:23-56`, `historical/backfill/BackfillWorker.java:49-113`, `BackfillTaskCoordinator.java:66-109`.
- Quote cache: `persistence/writer/RedisQuoteCacheWriter.java:17-77`.

### S2 dependency path

- Consumer/producer settings and listener factories: `ingestion/config/AnalyticsKafkaConsumerConfig.java:42-181`.
- Topic defaults and subscriptions: `ingestion/config/AnalyticsKafkaProperties.java:8-66`, `KafkaTopicSubscriptionConfig.java:49-127`.
- S1 instrument, calendar, and historical candle REST clients: `instrument/client/MarketDataInstrumentClient.java:31-186`, `MarketDataCalendarClient.java:27-111`, `MarketDataHistoricalCandleClient.java:31-121`. They target S1; no production S2-to-S3 HTTP client was found.
- State/time alignment and analytics assembly: `synchronization/service/MarketSnapshotBuilder.java`, `publishing/service/OptionAnalyticsProcessingService.java`.
- Persistence, cache, outbox and Kafka publication: `publishing/service/AnalyticsPublicationService.java:38-140`, `publishing/persistence/AnalyticsOutboxRepository.java:41-126`, `publishing/service/AnalyticsOutboxPublisher.java:35-91`.
- Redis snapshot and market-state stores: `publishing/redis/RedisAnalyticsSnapshotStore.java:20-179`, `marketstate/store/RedisMarketStateStore.java:24-210`.

### S3 dependency path

- Startup wiring: `app/main.py:52-145`.
- Kafka record handling, retry and durable-prefix commits: `app/kafka/consumer.py:62-143,173-193,260-435`.
- Source contracts and canonical event lineage: `app/ingestion/contracts.py:18-126,137-268`; `app/domain/models.py:66-91,194-218`.
- Validation, alignment and processing: `app/ingestion/processor.py:11-55`, `app/alignment/engine.py`, `app/ingestion/live_handler.py:33-125`.
- PostgreSQL event/snapshot transaction: `app/ingestion/durable_store.py:19-250`.
- Feature catalogue/calculators: `app/features/catalog.py:41-143` and `app/features/{candles,indicators,price,options,volatility,liquidity}.py`.
- Serving/API and local cache: `app/api/serving.py:255-518`, `app/api/routes.py:38-260`.
- Datasets/labels/Parquet: `app/datasets/`, `app/labels/`, `app/storage/datasets.py:33-90,450-485`.

## Cross-service contracts and ownership

- S1 publishes JSON market-data envelopes. Tick partition keys are decimal instrument-token strings (`KafkaTickEventPublisher.java:46-68`). S1 envelope metadata includes event ID/type, schema version, token, timestamps, producer epoch, trace ID and source instance (`publishing/model/EventMetadata.java:6-39`). Registry validation checks event type and envelope schema version, not full payload shape (`publishing/schema/MarketEventSchemaRegistry.java:19-45`).
- S2 consumes the market-data topics with auto-commit disabled, `read_committed`, manual acknowledgements, and configured topic/group values. S2 publication uses JSON and `acks=all` with producer idempotence; keys are underlying symbol when present, otherwise token text (`publishing/service/AnalyticsPublicationService.java:56-68`).
- S3 accepts S1 market-data contracts and `analytics.*` contracts. It preserves source event IDs and Kafka topic/partition/offset/key. Its durable key is source-service plus source-event-ID, or Kafka topic/partition/offset (`app/ingestion/durable_store.py:218-233`).
- S1 owns `market_data_db`. S2 analytics tables and S3 `feature_engineering_*` tables share the `market_analytics` database deployment. There is no evidence of an external schema registry.
- S2 consumes market-data REST APIs from S1 for instruments, calendar, and historical candles. S3 exposes feature and dataset APIs; no direct S1/S2 HTTP edge to S3 was established.
- Detailed topic defaults, observed partition lag, event timestamps, commit boundaries, formulas and provenance are in `PLATFORM-DATA-FLOW-AND-EVENT-CONTRACTS.md`.

## Database and Redis ownership

| Owner | PostgreSQL/Timescale objects | Redis objects |
|---|---|---|
| S1 | `market_ticks`, `market_candles_1m`, candle corrections, instrument/derivative master, backfill and recovery tables. | `mds:quote:{instrumentToken}` with an 18-hour TTL; process-local `ConcurrentHashMap` L1 cache. |
| S2 | Six analytics snapshot hypertables; `analytics_outbox`; `analytics_trigger_work`. | `analytics:snapshot:<entityKey>` and timestamp marker, written atomically by Lua with a 24-hour default TTL. `analytics:state:*` hashes and per-token quote strings have an 18-hour default TTL, but are updated non-atomically. |
| S3 | `feature_engineering_ingested_events`; `feature_engineering_latest_snapshots`; both writes are in one PostgreSQL transaction before Kafka offset commit. | Redis `INCRBY` trace-ID allocation. Feature-serving cache is process-local and bounded; not shared Redis state. |

## Mathematical and feature correctness inventory

### S2

The source contains BSM and Black-76 prices, IV solving, Greeks, multiple realized-volatility estimators, PCR/Max Pain, futures basis/carry, and spread/depth/microprice implementations. Important conventions verified in source:

- BSM uses `spot`, strike, annualized `T` in years, decimal continuously-compounded rate/dividend yield and decimal annual volatility. Theta is divided by 365. Greek service exposes theta per day and vega/rho per 1-point changes (`pricing/blackscholes/BlackScholesFormula.java:20-80`; `greeks/service/GreeksCalculationService.java:50-70`).
- Black-76 discounts a forward-based payoff; fallback forward uses cost of carry and is rounded to four decimals (`pricing/black76/Black76Model.java:28-68`, `ForwardPriceResolver.java:10-29`).
- IV solver defaults: 100 iterations, price tolerance `1e-6`, vol bracket `0.0001..5.0`, one upper expansion to 10.0 (`pricing/iv/BrentImpliedVolatilitySolver.java:29-182`).
- Close-to-close volatility has sample-variance and zero-mean realized-variance paths; OHLC estimators include Parkinson, Garman-Klass, Rogers-Satchell and Yang-Zhang. Annualization factors are caller-supplied; conventions are not centrally constrained.
- OI-PCR and volume-PCR are put/call ratios; invalid/missing legs are omitted, nonpositive denominators yield null. Max Pain excludes incomplete CE/PE pairs, requires at least three valid strikes, resolves payoff ties by nearest spot then lower strike, and records but does not apply lot size.
- Annualized basis is `((F-S)/S)/T*100`; implied carry is `ln(F/S)/T`. The calculators do not establish how callers calculate year fractions.
- Liquidity includes bid/ask spread, relative spread, aggregate top-five depth, imbalance and microprice. Crossed books are unavailable; zero total depth yields null imbalance.

Independent references do not validate every convention or extreme-input behavior. See the data-flow contract report for the formulas, units and paths.

### S3

`app/features/catalog.py:41-143` is the canonical feature definition source; `FEATURE_CATALOGUE.md:1-100` specifies IDs, formulas, units, lookbacks, quality, availability and lineage. The catalogue covers candle-derived prices, SMA/EMA/RSI/MACD/ATR/Bollinger/VWAP/ROC/ADX, price/tick returns and momentum, options/Greeks/CE-PE comparisons, PCR, historical/realized volatility, IV skew/rank/percentile, and liquidity/depth. Tests exist per domain, but no automated catalogue-to-implementation equivalence test was found. S2-provided Greeks/IV are consumed, not recalculated by S3. Cumulative S1 volume is not treated as an interval delta without an explicit same-session baseline.

## Reliability, delivery semantics, and failure boundaries

- S1 malformed/truncated binary frames are logged and dropped rather than durably quarantined. Tick candle state is updated before asynchronous Kafka success is known. Tick DB persistence is a separate application-event path; its batch writer can spill to JSONL and fail-stop if disk spooling and bounded requeue both fail.
- S1 candle persistence precedes finalized candle Kafka publication; persistence failure aborts publication. A successful DB write followed by Kafka failure can diverge because no outbox/transactional coordination was established. Late-candle corrections do not fully recompute OHLCV and are not confirmed as Kafka events.
- S1 ordinary Kafka publishing has no confirmed retry loop; default producer `acks=1`. The in-memory L1 quote map is not visibly bounded.
- S2 ingestion is manual-ack with retry/DLQ handling; producer uses `acks=all` and idempotence. PostgreSQL, Redis and Kafka are not one atomic transaction. Outbox publication can duplicate if Kafka succeeds but the published status is not committed; retries have no terminal attempt limit.
- S2 `RedisAnalyticsSnapshotStore` uses Lua to order and atomically update snapshot plus timestamp marker, but DB/Redis/outbox are not one distributed transaction. `RedisMarketStateStore` uses separate non-atomic commands and swallows/logs Redis errors.
- S3 commits Kafka only after PostgreSQL persistence. Durable event keys and snapshot timestamp rules make replay idempotent, but the effective guarantee is at-least-once plus idempotent database writes, not end-to-end exactly-once. Per-partition retries can continue after the configured exhaustion threshold; no terminal DLQ/quarantine was found, so poison records may block a partition indefinitely.
- S3 serving cache is process-local. Replicas may disagree until refresh/reload; PostgreSQL snapshots are reloaded at startup.

## Runtime baseline and observed constraints

The following are point-in-time or process-cumulative observations, not capacity guarantees:

- All six running service containers were healthy where health checks exist; S1 has no Docker healthcheck. Restart counts were zero and OOM-killed flags false. S2 health and S3 health/readiness had passed.
- S3 container was constrained to 1 CPU/1 GiB. Three samples over about 20 seconds showed 46.8-51.0% CPU and 1002-1004 MiB memory (97.8-98.1% of its limit).
- S3 consumer group lag by topic: normalized ticks 69,723; analytics pricing 40,929; analytics Greeks 44,213; candle topics zero. Total across these three backlogged topics: 154,865 records. S2's operational group showed zero lag on its listed inputs. Multiple inactive verification groups remain in Kafka; none were altered.
- S3 PostgreSQL event-persistence histogram: 121,443 observations, 2,655.211 seconds cumulative, mean 21.864 ms. This metric covers the persistence operation; it does not separate connection acquisition, SQL execution or commit.
- S1 Hikari: 10 idle, 0 active, max 25, 0 pending, 0 connection timeouts; cumulative acquire mean about 18 microseconds. S1 publish-latency histogram mean about 7.11 ms over 397,788 observations. Counters are cumulative and differently scoped; they do not reconcile automatically.
- PostgreSQL CPU sampled around 54-59%; memory about 1.67 GiB. Kafka had a single 237% CPU sample followed by 3% samples, so no sustained Kafka CPU claim is made.
- Kafka topics inspected are replication factor 1. In particular, normalized ticks have 16 partitions and 2-day retention. The broker inventory included test/verification groups; no offsets/topics were reset or deleted.
- Health was green, but this does not demonstrate freshness, sustained throughput, recovery, or no loss.

## Limitations, contradictions, and unresolved correctness risks

1. S1 describes UTC `Instant` timestamps, but candle buckets use epoch-second flooring while session bookkeeping uses Asia/Kolkata. Source does not establish that UTC bucket boundaries intentionally match exchange sessions; it also does not establish explicit market-open/close suppression.
2. S1 late correction updates selected fields and does not recompute volume/open/full OHLC. If a persisted candle is missing, the late tick is discarded. Gap imputation is present but direct invocation was not established.
3. S1 event registry checks envelope type/version, not full payload schema. No formal schema registry contract was found.
4. S1 process-local duplicate/order state is not durable across restart.
5. S2 numerical tests are substantial, but callers' year-fraction/day-count conventions, Black-76 external reference coverage, and all extreme numerical cases are not independently established.
6. S3's catalog and implementation generally agree, but formula equivalence is not automated; some MACD seed and option PCR/volume edge cases lack focused tests.
7. Dhan official OpenAPI says daily/intraday timestamps are seconds since 1980, but timezone labeling is absent. Official sources conflict on intraday request range/format, and `toDate` inclusivity is not explicit. Rolling-option history is relative to ATM/strike, not documented as arbitrary expired-contract lookup. S1 has an empty mapping table and no configured mappings.
8. No benchmark isolates PostgreSQL connection wait, SQL, commit, WAL or disk I/O. `pg_stat_statements` is not installed and `track_io_timing` is off. Do not attribute the S3 21.864 ms persistence mean to a specific sub-operation yet.

## Conclusion and proposed direction

Preserve the current S1/S2 financial-calculation ownership and S3 API/catalogue/dataset ownership. First add targeted observability and run a controlled S3 replay/profile; do not migrate to Flink until an equivalent workload proves a measurable benefit and formula/lineage parity. Keep the new Dhan adapter disabled until its timestamp epoch, timezone, intraday boundary, and provider mappings are explicitly validated; do not claim expired-contract coverage. Database changes should be driven by per-stage profiling, retention requirements and a rollback plan, not aggregate CPU or table size alone.

See:

- `PLATFORM-DATA-FLOW-AND-EVENT-CONTRACTS.md`
- `POSTGRESQL-TIMESCALEDB-PERFORMANCE-REPORT.md`
- `PLATFORM-SCALING-IMPLEMENTATION-PLAN.md`
