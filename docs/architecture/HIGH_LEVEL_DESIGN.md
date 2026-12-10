# Service 2 high-level design

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

The shared Batch 2 numerical core is implemented and available to both established legacy adapters and the independent aligned-history handoff. Runtime topology scheduling and authoritative v2 publication remain target design. [Current numerical boundary](LOW_LEVEL_DESIGN.md#current-batch-2-numerical-boundary)

Batch 1 was authorized from revision `5e2e3c9bf37c7ff0eeb48b82bdc8e24c5d74a965`. The ingress, router, context and shard-owner implementation appears in the [current architecture](CURRENT_ARCHITECTURE.md#current-opt-in-batch-1-shadow-path). Target diagrams below still include later chain coordination, numerical modules, historical workers and public outputs.

**TARGET — proposed architecture.** The [current architecture](CURRENT_ARCHITECTURE.md) documents implemented paths.

**READY FOR IMPLEMENTATION WITH EXPLICIT CONDITIONAL DECISIONS.**

This is the architecture baseline for review. [LLD](LOW_LEVEL_DESIGN.md) · [Decisions](TECHNOLOGY_DECISIONS.md) · [Contracts](DATA_AND_EVENT_CONTRACTS.md) · [Capacity](PERFORMANCE_ARCHITECTURE.md) · [Verification](TESTING_STRATEGY.md) · [Roadmap](IMPLEMENTATION_ROADMAP.md)

## Evidence and scope

MBDC local HEAD was verified clean at `b71d687e99ec9f610468795cbdced3d20a46358e`. Service 2 uses Java 21 and Spring Boot 3.3.2. The [onboarding](../onboarding), [integration audit](../integration-audit) and [quantitative specification](../quantitative-specification) document the source evidence. Frozen MBDC uses canonical keys with a qualified fallback. Earlier [live acceptance](../archive/S2-LIVE-ACCEPTANCE-REPORT.md) predates the pinned baseline. Existing [Compose](../../docker-compose.yml) runs one S2 service on the MBDC network. Shared-broker activation, production capacity and HA require separate evidence.

The architecture owns deterministic analytics, not acquisition, broker authentication, ML features or target windows, forecasts, strategy selection, risk or execution. S3/S4 own the configurable 5m and 15m forecasting priorities and other horizons. Calculation bars and scheduling are independent. Owner review remains for external analytical eligibility, release workload/SLO, downstream rollout and archive retention. Confirm the December 7, 2026 contract-dependent session cutover by eligible cohort. Frozen S1's segment schedule does not establish complete post-cutoff coverage.

## Context and containers

```mermaid
flowchart LR
  S1["Frozen MBDC: Kafka + authenticated REST/exports"]
  S3["S3 feature engineering"]
  S4["S4 prediction"]
  O["Operators / research reads"]
  subgraph S2["QFAE Java artifact, selectable runtime roles"]
    A["Live: ingress, context routing and partition processors"]
    C["Live: chain coordination and bounded expensive jobs"]
    B["Historical: coordinator and leased workers"]
    V["API and projections"]
    K["Shared Kafka, isolated S2 topics and ACL"]
    P["PostgreSQL/TimescaleDB, isolated S2 schema"]
    G["Garage, isolated S2 Parquet objects"]
    R["Redis optional latest cache"]
  end
  S1 --> A
  S1 --> B
  A <--> K
  C <--> K
  V <--> K
  V <--> P
  V <--> R
  B <--> P
  B --> G
  K --> S3
  G --> S3
  S3 --> S4
  O --> V
  V --> B
```

**Retain** Spring Boot/Actuator/Micrometer, existing Spring Kafka integrations for legacy/projection, authenticated S1 clients, numerical modules, JDBC/Timescale query patterns, outbox and versioned analytics facades. **Modify** wire decoding, state selection, correction/IV semantics, calculation scheduling, identity and output lineage. **Add** managed Kafka Streams stateful roles, deterministic dependency scheduling, chain barriers, grouping contracts and isolated Java historical processing. New roles share the code artifact. They can share a process on a workstation and be isolated on larger deployments. The numbered roadmap defines cutover boundaries.

## Live pipeline and ownership

```mermaid
flowchart LR
  A["Validate & preserve source coordinates"] --> J["S2 canonical journal"]
  J --> RT["Context/contract router"]
  RT --> P["Partition actor: apply state & align"]
  P --> Q["Pure pricing / Greeks / microstructure"]
  P --> CC["Chain cutoff partials"]
  CC --> CB["Coordinator combines one generation"]
  CB --> W["Bounded surface & scenario workers"]
  Q --> EV["Versioned output log"]
  CB --> EV
  W --> EV
  EV --> PR["Async projection / latest API"]
```

1. **Ingest and preserve.** Validate S1 envelopes, derive provider-qualified eligibility and preserve original topic/partition/offset/clock provenance. Journal normalized observations and invalid-exception records with Kafka transactions. Paused or missing-reference cases are explicit and replayable. A durable capped lane for unresolved identity holds records until expiry or authoritative resolution. Acknowledge S1 offsets with journal or durable failure record. Input ordering remains per source partition.
2. **Route.** Canonical identity governs logical dedup and reference resolution. Route options by immutable topology epoch, underlying, expiry, and strike bucket. Both sides at the same strike share a shard. Spot/futures context is owned by canonical underlying partition, then copied to the relevant option shards as versioned updates. Market snapshots never require synchronous calls to every shard or Redis.
3. **Own state.** One task at a time owns each explicit physical partition in its stage. Each partition can contain multiple logical shards. Changelog-backed stores hold quote rings, context history, reference versions, resolution status and pending work revisions. Input mutations, offset and emitted records commit as one Kafka transaction within the stage. On reassignment restore committed state before admitting work. Local disk is a restart accelerator. Redis is a rebuildable read projection.
4. **Control hot keys.** Underlying-only partitioning would serialize all NIFTY contracts. Instrument-only keys would scatter pairs and inflate cross-state synchronization. A small context-owner stage sequences admitted context and distributes bounded replicas; each shard coalesces derived latest work independently of raw journal fidelity. Immutable assignment plans balance shard partitions explicitly. Strike skew, producer quotas and per-underlying rate limits constrain burst work. Cold instruments can share physical partitions; rebalance a hot shard via a new topology epoch, not an in-place hash split.
5. **Aggregate by a named cut.** Chain aggregator owns `underlying + expiry`; it requests a generation with expected shards, pinned universe/context/reference versions and a cutoff. Shards return bounded partials plus actual input coordinates and coverage. Complete only after all expected valid responses and known ingest horizons meet the selected policy. A timeout yields partial/unavailable. Do not merge latest values independently across generations. Refits and scenarios have dedicated capped jobs, result IDs and admission budgets.

### Recovery sequence

```mermaid
sequenceDiagram
    participant K as Kafka
    participant A as Old task
    participant B as New task
    participant S as Changelog
    participant P as S2 projections
    K->>A: Assign partition / read committed
    A->>S: State mutations with result records and offsets
    Note over K,S: One Kafka transaction for this stage
    K-->>A: Revoke / fence
    K->>B: Assign new task
    B->>S: Restore committed state and pending work
    B->>K: Resume from committed offset
    K->>P: Deliver committed analytical observations
    P->>P: Batch upsert by immutable analytical ID
    P-->>K: Commit durable prefix
```

## Isolated historical execution

```mermaid
flowchart LR
  REQ["Bounded job request"] --> PIN["Select S1 published revisions and scope pins"]
  PIN --> IN["Pinned REST slices / Parquet export"]
  IN --> CUT["Validate coverage, manifests and as-of references"]
  CUT --> JOB["S2 leased deterministic Java chunks"]
  JOB --> FN["Same pure kernels as live"]
  FN --> FILE["Immutable checksummed Parquet parts"]
  FILE --> MAN["PostgreSQL revision manifest + outbox"]
  MAN --> EV["Dataset-ready notification / bounded export"]
```

Historical runs have explicit dataset revision, time mode, cohort, configuration, formula and input/reference version hashes. Fetch only supported S1 interfaces. Corrected and independently supported as-known modes are separate. Artifact identity is content and scope based. Job resume starts from committed chunk boundary including pre-roll or versioned overlap state. A corrected slice publishes a new analytical revision and invalidates only affected dependent windows. Rolling-option capture stays a distinct exploratory mode until frozen archive-correction and eligibility issues are resolved. Suspend historical work first when shared infrastructure is under pressure.

## Deployment evolution

| Profile | Initial planning envelope | Placement and scaling | Failure/cost implication |
| --- | --- | --- | --- |
| A development | 8 logical CPUs, 32 GiB, 200+ GiB SSD available. S2 live ~2 CPU/2–4 GiB, historical ~1 CPU/2 GiB within shared budget. | Existing Docker broker/DB/cache/object storage, one artifact with live/API and capped historical role. Replication 1 and independent consumer groups even here. Historical jobs off during live profiling unless explicitly testing contention. | Existing workstation cost. Single-host loss stops service and can lose local broker data. Transaction topic compatibility must be proven in isolated environment. S1 handles manual auth. |
| B dedicated server | Reference profile 16 physical cores, 64 GiB, 2 TB NVMe, 1–10 GbE; reserve 6 cores live, 4 historical, remainder broker/DB/API/OS. | Separate JVM processes from same artifact, dedicate historical I/O quotas and pools. Add live instances or rebalance fixed shards inside current partition map. | One host remains a failure domain. Cost categories are server, durable disk, backup and operator time; prices unavailable from project. |
| C distributed | Planning example 3 broker nodes, ≥2 S2 live nodes (each 16 cores/64 GiB), independent API and batch nodes. Size disks/network with benchmark. | Replicate S2 logs RF3/minISR2 where authorized, qualified HA PostgreSQL/object storage and broker failover. Autoscaling optional later. Increase topic/route capacity via epoch migration, not S1 change. | Higher infrastructure/admin cost, replication bandwidth and backup burden. Node failure survivability is conditional on real infrastructure and tests. |

A→B is role flags, quotas and placement after foundation ships. B→C is placement, replication provisioning, traffic rebalancing and recovery tests. Topic epoch changes and distributed storage policies need a migration plan and authorized infrastructure changes. No change to pure financial kernels across profiles.
