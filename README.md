# Quantitative Financial Analytics Engine (QFAE)

The opt-in private shadow path handles configured chain cuts and intraday and daily realized volatility. A chain cut can qualify for point-in-time use over retained Kafka input when causal fences and valuation checks pass. Managed reference and calendar evidence can trigger bounded reconciliation. The legacy path retains production authority. See the [current gaps and evidence](docs/quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#pre-102a-scope-decision).

Quantitative Financial Analytics Engine (QFAE) is Service 2. QFAE produces deterministic pricing, Greeks, volatility, futures, option-chain and liquidity analytics. Service 3 owns point-in-time features and training datasets. Service 4 owns forecasting and model training. Later services own decision support, independent risk and model evaluation. Order placement, automated trading and portfolio management are outside the product scope. See the [deployment migration runbook](docs/09-operations/CONFIGURATION_REFERENCE.md#service-identity-and-compatibility).

The adversarial review tightened IV conditioning, futures maturity, calculation cuts, corrected-bar lineage and shadow recovery. Verification and release gates are recorded in the [execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md#adversarial-review-of-prompts-6-and-7).

Batch 3 introduces point-in-time realized-volatility windows, IV-history comparisons and descriptive surface analytics. See the [calculation boundary](docs/architecture/LOW_LEVEL_DESIGN.md#batch-3-point-in-time-calculations) and [review ledger](docs/11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3).

Batch 2 adds the shared European pricing, implied-volatility and eight-Greek numerical core. See the [current calculation boundary](docs/architecture/LOW_LEVEL_DESIGN.md#current-batch-2-numerical-boundary) and [acceptance ledger](docs/11-roadmap/EXECUTION_TRACKER.md#batch-2-numerical-implementation).

Service 2 is the Java service for deterministic quantitative analytics in an internal Indian futures and options research platform. It consumes market data from the frozen Market Broker Data Cluster (MBDC). The legacy path serves existing analytics. Batch 1 adds an opt-in Kafka Streams shadow path for canonical observations and distributed market state. [Current flow](docs/architecture/CURRENT_ARCHITECTURE.md) · [Shadow runbook](docs/09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)

```mermaid
flowchart LR
  A["S1 MBDC — acquire, normalize and archive"] --> B["S2 — QFAE deterministic financial analytics"]
  A --> C["S3 — point-in-time features and labels"]
  B --> C
  C --> D["S4 — probabilistic forecasting"]
  D --> E["S5 — strategy and decision intelligence"]
  E --> F["S6 — independent risk management"]
  D --> G["S7 — model evaluation and learning"]
```

This diagram shows platform responsibilities. It does not imply deployment or runtime acceptance for every arrow. Five- and fifteen-minute forecast horizons belong to downstream configuration.

| Area | Current baseline | Target design for review |
| --- | --- | --- |
| Numerical analytics | Shared BSM, Black-76, Brent IV and eight Greeks, with five Greek fields in existing publications. Caller-owned point-in-time volatility and surface interfaces alongside legacy analytics. | Coherent live cuts, versioned historical reprocessing, attribution and publication acceptance |
| Live | Legacy Spring Kafka, token-based resolution and durable work/outbox. Optional canonical Kafka Streams shadow with journal, changelogs and bounded context fan-out. | Cohort qualification, coherent cuts and authority gating |
| Historical | Legacy token-scoped S1 candle client and volatility kernels | Independently bounded Java workers with revision-pinned reads, effective reference joins and versioned Parquet manifests |
| Output | Existing `analytics.*` event families, PostgreSQL/TimescaleDB snapshots, Redis latest values and REST | Proposed v2 grouped observations and dataset-ready notifications with reproducible lineage |
| Deployment | Java 21, Spring Boot 3.3.2, Maven, Docker Compose, Kafka, Redis, PostgreSQL/TimescaleDB and Flyway | Same core stack with separately bounded runtime roles, Kafka Streams and private S2 archival objects. Native engines, Flink, SIMD and S2 Iceberg have separate gates. |

MBDC is pinned to [`b71d687e99ec9f610468795cbdced3d20a46358e`](https://github.com/vishal-gite/market-data-service/tree/b71d687e99ec9f610468795cbdced3d20a46358e). The shadow decoder preserves its canonical key and qualification evidence, clock provenance and correction sequencing for supported inputs. The legacy path and historical replay retain documented limitations. Historical depth, public effective contract-spec history and public effective weight reads are unavailable through the audited interfaces.

## Build and test

Use Java 21. From Windows, run `./mvnw.cmd verify`; on Linux/macOS, run `./mvnw verify`. With local Maven, use `mvn verify`, or `mvn -o verify` when dependencies are cached. Live S1 and disposable PostgreSQL tests are opt-in. See the [configuration and verification guide](docs/09-operations/CONFIGURATION_REFERENCE.md).

For local service startup, supply PostgreSQL with TimescaleDB, Redis, Kafka and a reachable S1. Start with the variable names in [`.env.example`](.env.example). Keep actual credentials outside Git. Compose uses the existing S1 network and expects an analytics database and role to be provisioned. The service defaults to port 8082 and exposes Actuator health.

## Review path

Begin with the [documentation index](docs/README.md), [current architecture](docs/architecture/CURRENT_ARCHITECTURE.md), [quantitative specification](docs/quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [proposed architecture](docs/architecture/HIGH_LEVEL_DESIGN.md) and [execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md). Agents begin with [AGENTS.md](AGENTS.md).

Batch 1 starts from review revision `5e2e3c9bf37c7ff0eeb48b82bdc8e24c5d74a965`. The [tracker](docs/11-roadmap/EXECUTION_TRACKER.md) records implementation and verification status.
