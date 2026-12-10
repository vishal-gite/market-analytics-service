# Platform Data Flow and Event Contracts

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Audit date:** 2026-11-14. Source paths are relative to each service root unless prefixed with S1/S2/S3.

## End-to-end flow

```text
Kite WebSocket
  -> S1 binary frame parser/decoder
  -> S1 normalized tick + instrument identity
  -> quality/dedup/order validation
  -> in-memory 1m candle aggregation
  -> Kafka normalized tick
  -> S2 deserialization, state updates and freshness/alignment
  -> pricing / IV / Greeks / chain / volatility / futures / liquidity
  -> S2 PostgreSQL + Redis snapshot + transactional outbox
  -> S2 analytics Kafka events
  -> S3 Kafka contract decoding and canonical lineage
  -> validation, alignment and feature calculation
  -> S3 PostgreSQL event ledger + latest snapshot transaction
  -> Kafka offset commit
  -> process-local feature serving cache / API
  -> datasets, labels and local Parquet storage
```

This flow is backed by source in `S1 normalization/service/MarketDataNormalizationServiceImpl.java:76-121`, `S2 synchronization/service/MarketSnapshotBuilder.java` and `publishing/service/OptionAnalyticsProcessingService.java`, and `S3 app/ingestion/live_handler.py:33-125`.

## 1. S1 live event production

### Decode and normalization

- `KiteBinaryPacketDecoder.java:28-99` validates packet structure; quote/full packet fields are decoded at `:101-232`. Kite wire timestamps are epoch seconds (`:128-137,178-187`).
- `NormalizedTick.java:7-27` contains instrument token, ingress `Instant`, price/volume/OI, optional exchange `Instant`, timestamp source, and depth. Required ingress time, last price and timestamp source are non-null.
- `ExchangeTimestampNormalizer.java:22-39` uses ingress time when no exchange time exists, rejects null/pre-2020 exchange times, clamps excessive future skew to ingress time, and marks valid exchange time as `EXCHANGE_WIRE`.
- Price conversion uses segment-specific decimal scales and BigDecimal/HALF_UP rounding: `SegmentPriceUnitConverter.java:10-84`. Volume and OI use `VolumeAndOiNormalizer.java`.

### Validation and identity

`MarketDataQualityValidatorImpl.java:27-62,91-192` validates instrument master identity, active status, duplicate payloads and ordering. The validator uses process-local state. Duplicates and invalid events are quarantined/dropped rather than emitted to candle aggregation or the normal tick topic.

### Kafka contract

- Envelope: metadata + payload, both required (`publishing/model/MarketEventEnvelope.java:5-12`).
- Metadata: UUID event ID, event type, schema version, instrument token, timestamp, producer epoch, trace ID and source instance (`publishing/model/EventMetadata.java:6-39`).
- Event schema major version is 1; registry checks only event type and version, not the full payload (`publishing/schema/MarketEventSchemaRegistry.java:19-45`).
- Normalized tick key is decimal `instrumentToken`; trace and traceparent headers are attached (`publishing/kafka/KafkaTickEventPublisher.java:46-68`).
- Values use JSON serialization (`application.yml:22-31`). Producer default `acks=1`; no normal-send retry loop was confirmed.

### Tick failure boundary

Normalization sends accepted ticks to the in-memory candle aggregator before asynchronous Kafka success is known. The persistence/cache listener is another in-process application-event path (`persistence/writer/PersistenceEventListener.java:25-35`). Therefore DB persistence, candle memory state and Kafka publication are not one atomic unit. A Kafka send failure can leave state/persistence without the tick topic record.

## 2. S1 candle construction and publication

- Candle event time is exchange timestamp when present, otherwise ingress timestamp (`candle/aggregator/InMemoryCandleAggregator.java:48-50`).
- Bucket floors use epoch-second arithmetic with half-open intervals (`InMemoryCandleAggregator.java:52-54`, `candle/builder/TimeFrameBucketResolver.java:10-25`). Session-date bookkeeping and cumulative-volume baseline use Asia/Kolkata (`RollingCandleBuffer.java:33-57`). No explicit open/close bucket suppression was established.
- Closed 1m bars are rolled to 5m/15m (`MultiTimeFrameAggregator.java:23-113`). The roll-up uses first open, last close, max high, min low, summed volume and last OI. Incomplete/synthetic constituents mark derived bars synthetic/partial.
- Late ticks use `CandleCorrectionEngine.java:25-79`. It loads the persisted candle, updates high/low and selected metadata, but does not fully recalculate open/close/volume. No correction Kafka event was confirmed.
- Gap bars use prior close as OHLC, prior OI, zero volume and zero ticks (`GapImputationService.java:14-38`). Invocation from the audited base aggregator was not established.
- `MarketDataPublishingServiceImpl.java:84-118` persists a closed candle before Kafka publication; persistence failure aborts Kafka publication. Successful persistence followed by Kafka failure can leave the DB ahead. Synthetic candles may be persisted but are not published as finalized market data.

## 3. S2 market input, analytics and publication

### Inbound market data and time semantics

- Defaults are in `ingestion/config/AnalyticsKafkaProperties.java:8-66`; subscriptions/event validation in `KafkaTopicSubscriptionConfig.java:49-96`.
- S2 consumer uses auto-commit off, `read_committed`, manual acknowledgements, configured concurrency and bounded max poll records (`AnalyticsKafkaConsumerConfig.java:42-70,126-181`).
- `IncomingMarketEvent.java:14-21,82-89,137-158` carries Kafka source topic/partition/offset/key, publication metadata, exchange timestamp, timestamp source, schema version and trace ID. Metadata publication time is distinct from market exchange time.
- State updaters use the effective event timestamp and reject older values (`UnderlyingStateUpdater.java:54-81`, `OptionStateUpdater.java:56-77`, `FuturesStateUpdater.java:56-77`).
- S2 REST clients obtain instrument master/derivative chain, calendar and historical candles from S1. Base URL defaults to `http://localhost:8080`, with compose override (`application.yaml:39-43`, `docker-compose.yml:18-21`). Failures vary by endpoint: some return `Optional.empty()`, some throw `IllegalStateException`; see `MarketDataInstrumentClient.java:105-186`, `MarketDataCalendarClient.java:74-111`, `MarketDataHistoricalCandleClient.java:78-121`.

### Source-default inbound topics

These are source defaults, not guaranteed effective runtime values; `analytics.ingestion.kafka.*` can override them.

| Topic | Purpose |
|---|---|
| `marketdata.ticks.normalized` | normalized S1 ticks |
| `marketdata.candles.1m` | S1 1m candles |
| `marketdata.candles.5m` | S1 5m candles |
| `marketdata.candles.15m` | S1 15m candles |
| `marketdata.candles.htf` | higher-timeframe candle contract |
| `marketdata.system.events` | market/system state |
| `marketdata.quality.dlq` | quality/quarantine |
| `marketanalytics.ingestion.invalid.dlq` | S2 invalid-ingestion DLQ |

Topic defaults: `AnalyticsKafkaProperties.java:8-66`. S2 explicitly declares creation of 5m/15m/HTF and invalid-event DLQ topics with three partitions/one replica (`KafkaTopicSubscriptionConfig.java:98-127`); it does not declare creation of every upstream topic there.

### Financial analytics

S2 is the calculation owner. Do not port these calculations to Flink/S3 without field-by-field compatibility evidence.

| Area | Verified convention | Source |
|---|---|---|
| BSM | `d1=[ln(S/K)+(r-q+sigma^2/2)T]/(sigma*sqrt(T))`; `d2=d1-sigma*sqrt(T)`; call/put discount spot by `q` and strike by `r`. `T` years; `r`, `q`, sigma decimal annual values. Theta divided by 365. | `pricing/blackscholes/BlackScholesFormula.java:20-80` |
| Black-76 | discounted forward payoff with `d1=[ln(F/K)+0.5*sigma^2*T]/(sigma*sqrt(T))`; fallback forward `S*exp((r-q)T)` rounded to 4 decimals. | `pricing/black76/Black76Model.java:28-68`, `ForwardPriceResolver.java:10-29` |
| Greeks | Delta/gamma standard derivatives; theta exposes annual and daily; vega and rho expose raw and per-point values. Default theta basis 365, vega per 1% IV point, rho per 1% rate point. | `greeks/calculator/BlackScholesGreeksCalculator.java:38-166`, `greeks/model/OptionGreeks.java:10-21`, `greeks/service/GreeksCalculationService.java:50-70` |
| IV | Brent-style solver: 100 iterations; price tolerance `1e-6`; volatility bracket `0.0001..5.0`, one upper expansion to 10.0; explicit status and arbitrage-bound validation. | `pricing/iv/BrentImpliedVolatilitySolver.java:29-182`, `ImpliedVolatilityBoundsValidator.java:15-60` |
| Realized volatility | Close-to-close sample variance and zero-mean realized variance; annualization factor is caller-provided. OHLC estimators include Parkinson, Garman-Klass, Rogers-Satchell and Yang-Zhang. | `volatility/realized/RollingVolatilityCalculator.java:17-59` and estimator calculators |
| PCR | OI-PCR = put OI/call OI; volume-PCR = put volume/call volume. Missing legs omitted; positive interval OI/volume changes only for change metrics; null for missing chain or nonpositive call denominator. | `optionchain/pcr/OiPcrCalculator.java:15-123`, `VolumePcrCalculator.java:15-106` |
| Max Pain | Sum of call OI*max(0,S-K) and put OI*max(0,K-S); excludes incomplete pairs, requires >=3 valid strikes, ties nearest spot then lower strike. Lot size recorded but not applied in payoff arithmetic. | `optionchain/maxpain/SettlementPayoffCalculator.java:10-55`, `MaxPainCalculator.java:49-128` |
| Futures | absolute basis `F-S`; annualized basis `((F-S)/S)/T*100`; implied carry `ln(F/S)/T`. `T` derivation/day count is caller-owned and not centrally established. | `futures/basis/FuturesBasisCalculator.java:8-17`, `AnnualizedBasisCalculator.java:8-20`, `ImpliedCarryCalculator.java:8-20` |
| Liquidity | spread `ask-bid`; relative spread `spread/mid*100`; depth imbalance `(bidQty-askQty)/(bidQty+askQty)`; microprice is depth-weighted mid. Crossed quotes/zero depth are unavailable. | `liquidity/spread/`, `liquidity/depth/` calculators |

Tests exist for IV solver/independent option benchmark, volatility estimators, PCR, Max Pain, futures and liquidity. The tests do not independently validate every external pricing convention or every extreme input.

### Analytics publication and outbox

Source defaults from `publishing/kafka/AnalyticsTopicResolver.java:17-43`:

| Event | Default topic |
|---|---|
| Pricing | `analytics.instrument.pricing` |
| Greeks | `analytics.instrument.greeks` |
| Liquidity | `analytics.instrument.liquidity` |
| Underlying volatility | `analytics.underlying.volatility` |
| Volatility surface | `analytics.options.surface` |
| Option chain | `analytics.options.chain` |
| Futures | `analytics.futures.analytics` |
| Quality | `analytics.quality.events` |

Names are overrideable. Key is underlying symbol when present, otherwise instrument token text (`AnalyticsPublicationService.java:56-68`). Producer uses string keys/JSON values, `acks=all`, idempotence (`AnalyticsKafkaConsumerConfig.java:86-124`).

Outbox enqueue is transactional and de-duplicates by event ID. Claim uses `FOR UPDATE SKIP LOCKED`, recovers processing rows locked for more than five minutes, and increments attempts. Publish is synchronous, normally scans every second, takes up to 50 records and waits up to 30 seconds. Failure returns to pending with exponential retry up to five minutes, with no terminal attempt limit (`AnalyticsOutboxRepository.java:41-126`, `AnalyticsOutboxPublisher.java:35-91`). Kafka success followed by process failure before status update can cause duplicate delivery.

## 4. S3 feature ingestion, calculation, storage and serving

### Event contract and lineage

- S1 tick event time is exchange timestamp when present, otherwise system ingress (`app/ingestion/contracts.py:137-146`).
- S1 candle event time is `bucket_end_time` (`contracts.py:177-184`).
- S2 `analytics.*` events use `marketAsOfTimestamp` as source event time and preserve `calculatedAt`, source event IDs, analytics run ID and optional model/config versions (`contracts.py:78-95,218-243`).
- Canonical source identity stores event ID, schema version, event/source timestamps, topic, partition, offset and key (`contracts.py:247-268`, `domain/models.py:66-91,194-218`).
- No external schema registry/compatibility enforcement was found. Topic-prefix parsing treats `analytics.*` as analytics schema v1.

### Processing and durability

- `KafkaIngestionConsumer` disables auto-commit, bounds poll records, rotates partitions, processes per-partition durable prefixes, pauses/retries failed partitions, and commits only after handler persistence (`app/kafka/consumer.py:62-95,173-193,260-390`).
- Retry threshold is logged but does not end retry scheduling; no terminal DLQ/quarantine was found (`consumer.py:333-360`).
- `LiveFeatureEventHandler` validates/aligns/calculates, writes through `PostgresFeatureEventStore`, publishes to a bounded process-local serving cache, then allows offset commit (`app/ingestion/live_handler.py:33-125`).
- Event ledger insert and latest-snapshot upserts share a PostgreSQL transaction (`app/ingestion/durable_store.py:106-176`). Duplicate durable events are confirmed without recalculation; event identity uses source service/event ID, falling back to Kafka coordinates (`durable_store.py:85-91,218-233`).
- Snapshot writes reject older timestamps, merge equal-time feature values, and reject conflicting same-key payloads (`durable_store.py:143-216`).
- Each persistence/duplicate lookup opens a new DB connection in the reviewed implementation; no connection pool was visible in `durable_store.py`.

### Canonical feature contract

`app/features/catalog.py:41-143` and `FEATURE_CATALOGUE.md:1-100` are canonical. Feature output includes lineage, event timestamp, lookback, quality, availability and diagnostics. Key invariants:

- Indicators include SMA, SMA-seeded EMA, Wilder RSI/ATR/ADX, MACD, population-standard-deviation Bollinger, session VWAP and ROC. Lookbacks/warmups and defaults are in `FEATURE_CATALOGUE.md:29-44`; implementations are in `app/features/indicators.py:101-410`.
- Price features include candle shape/range, rolling values, percent/log returns, momentum/acceleration and tick lookbacks. Tick windows require strictly increasing same-session observations and warm up after restart (`app/features/price.py:29-165,286-315`; catalogue lines 21-25).
- Options features preserve S2 IV/Greeks without rescaling, require exact contract/expiry/session for history, and include strike distance/moneyness, premium changes, Greek changes, CE/PE comparison, OI/volume and PCR (`app/features/options.py:160-220,270-643`; catalogue `:93-124`).
- Volatility includes annualized historical and realized volatility, IV level/change, nearest-OTM put-minus-call skew, IV rank and percentile (`app/features/volatility.py:55-100,180-406`; catalogue `:125-133`).
- Liquidity includes spread, top-N depth, imbalance, quote age, one-sided quotes, interval volume and OI (`app/features/liquidity.py:42-90,180-282`; catalogue `:135-143`).
- Missing/non-contiguous intervals produce warming/partial/unavailable states; formulas do not bridge gaps by default. S1 cumulative volume is not treated as an interval delta without a same-session baseline. S2 PCR is consumed, not recalculated.

Tests cover each feature domain (`tests/test_feature_{candles,indicators,price,options,volatility_liquidity}.py`). A fully automated catalogue-to-code formula equivalence test was not found. Some MACD seed and option PCR/volume edge cases need focused coverage.

### Serving, dataset and Redis contracts

- Serving API routes: `/api/v1/features/definitions`, `/api/v1/features/query`, dataset and manifest routes (`app/api/routes.py:38-260`).
- Cache is process-local, bounded by entry count and TTL; latest-only, rejects out-of-order values, and API freshness rejects data older than configured max age (`app/api/serving.py:255-518`).
- PostgreSQL snapshots reload at startup, but replicas do not share the live cache.
- Redis is used for trace-ID `INCRBY` allocation (`app/core/trace_id_allocator.py:1-66`); its failure can block production startup. Feature snapshots are not stored in Redis.
- Datasets are versioned local Parquet directories with manifest, checksums, row counts, schema and lineage (`app/storage/datasets.py:33-90,450-485`). No object-store archive was found.

## 5. Topic inventory and runtime lag snapshot

Source defaults/creation are described above. S1 configures normalized ticks (16 partitions), 1m candles (8), quality DLQ (3), system events (3), and 5m/15m candle topics. Runtime Kafka inspection found replication factor 1. S2 pricing and Greeks topics had three partitions each in the observed cluster.

| Consumer group | Topic | Observed lag |
|---|---|---:|
| `market-analytics-service-v1` | listed market-data inputs | 0 |
| `feature-engineering-live-v1` | `marketdata.ticks.normalized` | 69,723 |
| `feature-engineering-live-v1` | `analytics.instrument.pricing` | 40,929 |
| `feature-engineering-live-v1` | `analytics.instrument.greeks` | 44,213 |
| `feature-engineering-live-v1` | observed candle topics | 0 |

These are point-in-time offsets, not throughput or freshness guarantees. Other inactive verification groups were present; no group offsets or topics were modified.

## 6. Dhan historical provider: verified facts and compatibility gates

**Official documentation checked read-only on 2026-11-14:** `https://dhanhq.co/docs/v2/historical-data/`, `/expired-options-data/`, `/authentication/`, `/annexure/`, `/instruments/`, root `/docs/v2/`, and the official OpenAPI document `https://api.dhan.co/v2/v3/api-docs`.

- Daily endpoint: `POST https://api.dhan.co/v2/charts/historical`; `securityId`, `exchangeSegment`, `instrument`, `fromDate`, `toDate`; daily `toDate` is documented as non-inclusive. Daily response contains parallel OHLCV/timestamp arrays and optional OI.
- Intraday endpoint: `POST https://api.dhan.co/v2/charts/intraday`; intervals 1/5/15/25/60 minutes, maximum 90 days per call, last five years stated for active instruments. The intraday `toDate` boundary is not explicitly documented as inclusive or exclusive.
- Expired-option endpoint: `/v2/charts/rollingoption`, up to 30 days per call and five years of rolling data. It is ATM-relative, not documented as exact arbitrary expired-contract retrieval.
- Authentication uses `access-token` and requires an active Data API subscription. Tokens are time-limited. Never hardcode them.
- General Data API rate row says 5 requests/second and 100,000/day, but docs do not explicitly map each `/charts/*` endpoint to that row. Treat it as a conservative candidate limit pending confirmation.
- The OpenAPI schema describes `/charts/historical` and `/charts/intraday` timestamps as seconds since 1980-01-01. The rolling-option endpoint instead describes its timestamps as Unix seconds. This is inconsistent across the chart endpoints; using Unix seconds for ordinary daily/intraday candles would shift data by ten years. Timezone labeling is still absent, so configure it explicitly.
- Official OpenAPI and markdown pages conflict on intraday range semantics: OpenAPI says current day and date-only fields, while markdown says up to five years with 90-day calls and shows datetime fields. Intraday `toDate` inclusion is not explicit. The adapter must require explicit configuration and must not infer either behavior.
- The official instruments page's column table does not identify the security ID column name. Chart endpoint enum values exclude currency instruments. OpenAPI/docs also disagree on rolling-option expiry codes. Do not invent a mapping or use rolling options as arbitrary expired-contract history.
- S1 `HistoricalDataProvider` takes a canonical `long instrumentToken` (`historical/client/HistoricalDataProvider.java:8-17`). A disabled-by-default Dhan adapter and a schema for explicit composite-identity mappings have since been added, but no mappings are seeded and the migration was not applied. The adapter must remain unselected until the epoch, boundary, timezone, and mapping values are explicitly validated.
- OpenAPI chart enums list `NSE_EQ`, `NSE_FNO`, `BSE_EQ`, `BSE_FNO`, `MCX_COMM`, `IDX_I`; instruments include `INDEX`, `FUTIDX`, `OPTIDX`, `EQUITY`, `FUTSTK`, `OPTSTK`, `FUTCOM`, `OPTFUT`. The generic annexure includes currency values omitted by the chart schema. The CSV documentation does not identify its own security-ID field. Validate each mapping against the actual authorized master and endpoint enum, not inferred CSV column names.
- The disabled adapter now requires an explicit epoch, unit, request timezone, intraday end-boundary choice, and bounded request rate. It converts the documented 1980 epoch correctly, sends numeric interval values, and validates chart enums/mapping identity. Targeted mock-based tests passed. This does not resolve Dhan's official-doc contradictions or verify a live provider response.

**Conclusion:** Dhan historical retrieval remains disabled and unverified end-to-end. The adapter code is prepared to fail closed, but do not persist provider responses until operator settings and each mapping are reviewed against provider contracts, the migration is reviewed/applied through normal change control, and timestamp/timezone/boundary behavior is confirmed. The rolling-option endpoint must not be presented as arbitrary expired contract history.
