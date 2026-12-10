# 02 Platform architecture and service boundaries

```mermaid
flowchart LR
    Live["Kite live feed"] --> Hot["MBDC decode, normalize, identify, validate and aggregate"]
    Hot --> TS["TimescaleDB and Redis"]
    Hot --> K["Kafka ticks, candles and correction notifications"]
    Brokers["Kite and Dhan historical APIs"] --> Backfill["MBDC jobs, checkpoints, coverage and archive publication"]
    Backfill --> TS
    Backfill --> Archive["Kafka archive streams"]
    Archive --> Flink["Flink archive and bounded derivation"]
    Flink --> Lake["Iceberg / Parquet in Garage"]
    Lake --> API["MBDC revision metadata, bounded reads and candle export"]
    Backfill --> Ready["Kafka manifest and revision notifications"]
    K --> S2["S2 quantitative analytics"]
    API --> S2
    Ready -. "historical integration to audit" .-> S2
    K --> S3["S3 features, labels and training datasets"]
    S2 --> S3
    S3 --> S4["Future S4 forecasting and inference"]
    S4 --> Future["Future strategy, portfolio, risk and controlled execution"]
```

**MBDC** owns collection, identity, provenance, calendars, quality, aggregation, corrections, persistence, archive, historical query and distribution. Live Java processing publishes normalized ticks and 1m/5m/15m candles. The historical path chunks and checkpoints backfill, tracks coverage and publishes archival work. Flink writes Iceberg/Parquet and derives timeframes with session-aware rules. Corrections have durable publication and stale-partition reconciliation. Live bucketing and bounded historical derivation are distinct paths. See [MBDC baseline](03_MBDC_FROZEN_BASELINE.md).

**Service 2** consumes eligible live data and should support independently configurable historical analytics. It owns valuation, IV, Greeks and reusable derivative, volatility and liquidity analytics with quality, lineage and version information. Current wiring and planned historical integration are described in the [S2 inventory](04_SERVICE_2_INITIAL_UNDERSTANDING.md).

**Service 3** owns rolling and lagged ML features, transformations, point-in-time joins, labels, training datasets and feature serving. Its local Python/FastAPI snapshot has feature, label and dataset code plus Kafka integration context. Some feature calculations overlap descriptive S2 analytics, especially volatility and liquidity. Output ownership and reuse need agreement before changing either contract.

**Future Service 4** owns statistical and ML training, walk-forward evaluation, calibration, model versioning, drift and inference. Strategy, backtesting, capital allocation, risk, execution and market intelligence remain outside the current S2 programme.

## Invariants

- Preserve effective-dated canonical identity and original provider identifier, units, timestamps and provenance. Keep contract, rolling series, dataset, revision, logical event and publication attempt identities distinct.
- Keep exchange event, last trade, receipt, processing and point-in-time availability distinct. Apply session boundaries and track synthetic, partial, missing, stale and rejected inputs.
- Kafka is at least once. Ordering is per partition, with independent topics and possible key changes on canonical resolution. Consumer deduplication must follow each event's identity semantics.
- Historical job completion, verified coverage, published dataset readiness and snapshot availability are separate states. Revisions are immutable and pinned candle reads must fail if the pin cannot be honored. Correction notifications can indicate later reconciliation without changing an earlier published revision.
- Broker ingestion and provider switching stay with frozen S1. Feature/label engineering, forecast horizons, execution and operational trading stay outside S2.
