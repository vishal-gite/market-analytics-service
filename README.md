# Market Analytics Service

Service 2 is the Java service for deterministic quantitative analytics in an internal Indian futures and options research platform. It consumes market data from the frozen Market Broker Data Cluster (MBDC), evaluates eligible observations, and serves versioned analytics to Service 3. The current baseline includes working components and documented correctness gaps. The target design awaits independent architecture review before implementation.

```mermaid
flowchart LR
  A["S1 MBDC — acquire, normalize and archive"] --> B["S2 — valuation, volatility and market analytics"]
  A --> C["S3 — point-in-time features and labels"]
  B --> C
  C --> D["S4 — probabilistic forecasting"]
  D --> E["Later strategy, risk and execution"]
```

This diagram shows platform responsibilities. It does not imply deployment or runtime acceptance for every arrow. Five- and fifteen-minute forecast horizons belong to downstream configuration.

| Area | Current baseline | Target design for review |
| --- | --- | --- |
| Numerical analytics | BSM, Black-76, Brent IV, five primary Greeks, realized-volatility estimators, descriptive surfaces, futures, chain and depth calculations | Validated boundary/status semantics, eight Greeks, safer price/clock eligibility, attribution and independent numerical acceptance |
| Live | Spring Kafka consumers, active-master token resolution, in-memory market state, Redis cache, JDBC-backed V4 trigger work, transactional outbox | Canonical partition ownership, Kafka Streams changelogs, bounded context fan-out and consistent chain cuts |
| Historical | Legacy token-scoped S1 candle client and volatility kernels | Independently bounded Java workers with revision-pinned reads, effective reference joins and versioned Parquet manifests |
| Output | Existing `analytics.*` event families, PostgreSQL/TimescaleDB snapshots, Redis latest values and REST | Proposed v2 grouped observations and dataset-ready notifications with reproducible lineage |
| Deployment | Java 21, Spring Boot 3.3.2, Maven, Docker Compose, Kafka, Redis, PostgreSQL/TimescaleDB and Flyway | Same core stack with separately bounded runtime roles, Kafka Streams and private S2 archival objects. Native engines, Flink, SIMD and S2 Iceberg have separate gates. |

MBDC is pinned to [`b71d687e99ec9f610468795cbdced3d20a46358e`](https://github.com/vishal-gite/market-data-service/tree/b71d687e99ec9f610468795cbdced3d20a46358e). Its canonical key has a provider-qualified fallback. S2 currently loses some identity and clock provenance, and correction ordering and point-in-time replay remain open. Historical depth, public effective contract-spec history, and public effective weight reads are unavailable through the audited S1 interfaces. No full-scale throughput or production certification is claimed.

## Build and test

Use Java 21. From Windows, run `./mvnw.cmd verify`; on Linux/macOS, run `./mvnw verify`. With local Maven, use `mvn verify`, or `mvn -o verify` when dependencies are cached. Live S1 and disposable PostgreSQL tests are opt-in. See the [configuration and verification guide](docs/09-operations/CONFIGURATION_REFERENCE.md).

For local service startup, supply PostgreSQL with TimescaleDB, Redis, Kafka and a reachable S1. Start with the variable names in [`.env.example`](.env.example). Keep actual credentials outside Git. Compose uses the existing S1 network and expects an analytics database and role to be provisioned. The service defaults to port 8082 and exposes Actuator health.

## Review path

Begin with the [documentation index](docs/README.md), [current architecture](docs/architecture/CURRENT_ARCHITECTURE.md), [quantitative specification](docs/quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [proposed architecture](docs/architecture/HIGH_LEVEL_DESIGN.md) and [execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md). Agents begin with [AGENTS.md](AGENTS.md).

The source arrived as an extracted tree without Git metadata. The initial review commit establishes Service 2 provenance for this snapshot; the exact review revision is the checked-out Git object (`git rev-parse HEAD`) and is recorded in the publication report. No inferred predecessor revision is assigned.
