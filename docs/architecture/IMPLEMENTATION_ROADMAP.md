# Service 2 implementation roadmap

## Pre-10.2A decision and order

The [current gap assessment](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#pre-102a-scope-decision) is the scope decision for advancing to performance engineering. It preserves the bounded F1/F2 capabilities and identifies three concrete correctness gaps. This assessment authorizes documentation only.

1. Establish strict series rate admissibility and latest effective selection with PostgreSQL evidence. Confirm the existing QFAE exact-date correction and history semantics. If an upstream compatibility change is necessary, review and publish the smallest MBDC change before updating QFAE. See Q-G01.
2. Repair positively contradicted retained daily windows with incomplete replacement evidence and fail closed on unknown IV provenance at upgrade. Both workstreams can reuse the existing private owner topology and immutable projections. See Q-G02 and Q-G03.
3. Pin the corrected compatible baselines. Validate current/as-of/observed-prefix and unaffected-scope behavior across isolated Kafka/SQL, two owners and an application restart. Qualify the NIFTY/BANKNIFTY cohort and scope proofs with synthetic evidence first. Treat genuine provider and deployed-data limitations as explicit restrictions. See Q-G04.
4. Begin Prompt 10.2A only after those correctness gates close. Run the [workload ladder](PERFORMANCE_ARCHITECTURE.md#pre-102a-qualification-workload), profile the existing system, then choose measurable experiments. Track upper tiers separately from the initial 1,000/s sustained qualification gate.
5. Prompt 11 owns revision-pinned historical selection and bulk processing. Validate per-contract coverage and actual availability before Service 3 integration. Service 3 then owns features, continuous futures and labels, with downstream modeling, strategies, risk and learning in their own services.

Keep existing freeze and authority boundaries. Excluded from this assessment are production code, migrations, subscriptions, new providers/paid feeds, new infrastructure, production authority or offset changes and optimization. Subsequent scope excludes creating synthetic quote retractions, unsupported order-flow/signed dealer assertions, guaranteed profitability, portfolio/order execution and selecting a replacement language or stream processor before evidence. Optional market context and additional analytics need evidence of predictive or operational usefulness and a separately approved scope.

Prompt 11 traceability queue includes futures rollover and expiry-wise OI migration, price/OI classifications, the ATM straddle implied-move proxy, horizon-matched IV and realized volatility, volatility risk-premium proxies, expiry-sensitive repricing and joint spot/volatility/time scenarios, volume profile, and eligible participant positioning. Reconcile each with source evidence and existing deterministic scope before implementation. Cost-aware strategy evaluation, risk of ruin, and independent abstention belong to downstream strategy and risk services.

Prompt 7 establishes caller-owned Batch 3 calculations. Coherent chain scheduling and archival/reprocessing remain in their subsequent approved batches. [Requirement ledger](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3)

Batch 2 numerical evidence and remaining handoff gates are tracked in the [execution tracker](../11-roadmap/EXECUTION_TRACKER.md#batch-2-numerical-implementation). Subsequent work requires separate authorization.

The [execution tracker](../11-roadmap/EXECUTION_TRACKER.md#batch-1-traceability) records the delivered Batch 1 path against the approved review revision. Future batches remain gated. The baseline Git revision is `5e2e3c9bf37c7ff0eeb48b82bdc8e24c5d74a965`.

**READY FOR BATCH 1 SHADOW IMPLEMENTATION WITH EXPLICIT CONDITIONAL DECISIONS.** Production activation requires the gates below. The freeze applies to MBDC at `b71d687e99ec9f610468795cbdced3d20a46358e`.

## Execution checklist and baseline

- [x] Reconcile existing deployment, frozen source, onboarding, integration and mathematical requirements.
- [x] Select target stack, source/derived clocks, ownership, migration and failure boundaries.
- [x] Define contracts, resource envelopes, benchmark design and dependency gates.
- [x] Map requirements and risks to finite batches. Implementation and runtime gates remain open.

Proposed paths below are scoped to S2. Production changes, new topics and additive migrations occur only in later authorized batches. Existing V1–V6 migrations stay intact. Every batch captures input fixture hashes, tests, declared known gaps and release evidence. [HLD](HIGH_LEVEL_DESIGN.md) · [LLD](LOW_LEVEL_DESIGN.md) · [Verification](TESTING_STRATEGY.md)

## Dependency-ordered batches

| Batch / dependence | Scope, artifacts and reuse | Verification, exit and exclusions |
| --- | --- | --- |
| **1 — Canonical ingress and ownership** | Reuse `ingestion/deserializer/*`, S1 instrument/calendar clients, validators and synchronization rules. Add versioned source/identity/clock DTOs, Streams ingress/router/shard owners, changelog stores, routing plan and shard progress. Change S2 `pom.xml` only for compatible Streams. S2 internal topics/app IDs, scoped ACL, no upstream changes. No DB migration required for journal/owner identity. | T02/T03 with frozen fixtures, cross-source identity, timing/CAS policy, topic/partition fallback, durable quarantine, replay/rebalance and two workers. Source journal mode shadowed. Exit on no silent logical loss and preserved clocks/refs. No financial math changes except gating unavailable inputs. |
| **2 — Verified pricing and IV kernels** / design + B1 DTO shape; can implement isolated in parallel with B1 runtime proof | Refactor compatible functions in `pricing/*`, `greeks/*`, `quality/validator/*`, `publishing/service/OptionAnalyticsProcessingService`. Share price intermediates, fix bounds/solver/invalid values, add higher Greek vector and model/source reference tags. No new library or storage. | T01 oracle grid, near expiry, fixed-forward vs BSM, invalid statuses, published nulls. Exit on reproducible acceptance and no duplicate formula path. No native/vector changes. |
| **3 — Volatility, futures and forwards** / B1–2 | Correct `volatility/realized/*`, reuse `futures/basis/*`, `futures/service/*`, add parity and forward bands, explicit clock, gaps, session and stat variance policy. Build descriptive P1 surface/skew/term structure and supervised optional observed VIX context. Cohort policy config and epoch-compatible state. | T01/T02/T05/T07 unit and fixtures. Exit on session/overnight parity and covered eligible outputs. No SVI replication/VIX engine or trained forecasting. |
| **4 — Coherent chain, liquidity and attribution** / B1–3 | Reuse chain, liquidity and quality components; add ChainCutCoordinator, dependency scheduler, bounded expensive-work role, attribution/scenarios and gross exposures with units. Implement `publishing/*` S3 v2 grouped contract, projection migration with immutable output IDs and indices, and public S2 topic families. Legacy outbox retained for compatibility. | T04/T05/T06 owner fencing, hot-key and missing shard tests, exact vs Taylor, projection replay, old/new compatibility. Exit on full cohort or explicit partial, durable reads, S3 fixture gating. Signed positions and execution excluded. |
| **5 — Historical revisions and reuse** / B1–4 contracts | `historical/*` pinned S1 clients, job/lease/chunk API, SQL additive job/manifests/outbox usage, immutable Garage Parquet parts and dataset-ready output. Shared kernel run with bounded replay and window overlap; corrected-version impact. | T07 real pinned/export/coverage tests, object+SQL crash and cancellation, immutable revisions plus as-known eligibility. Exit on reproducible eligible dataset. No Iceberg catalog or Flink unless separate promotion, no rolling exact-contract claims. |
| **6 — Scalability and reliability** / B1–5 | `analytics/trigger`, Streams topology, bounded resource config, benchmarks and observability. Test fan-out budgets, tail, partition fairness and storage. One exclusive authority cutover, retire legacy scheduler/state only after coverage and rollback. Compatible output adapter fenced by cohort. | T03–T09 repeatable runtime and performance under agreed Profile A/B. Exit on measured scope/SLO plus safe recovery or constrain scope explicitly. Native/Vector/Flink promotion separately gated. No new S1 operational dependency. |
| **7 — Integrated acceptance and documentation freeze** / B1–6 | Conduct authorized integrated S1 fixture / S2 / S3 validation, publish versioned compatibility matrix, operational runbooks, known gaps/owner acceptance, traceability, before/after evidence. Keep post-freeze changes governed. | T01–T09 with sample digests, observed latency/resource data and mode boundaries, known limitations signed. Document any unverified deployment mode. Exit on owner approval of frozen version, reproducible release and rollback evidence. No Prompt 5 action in this architecture pass. |

### Rollout and rollback

Stage source inputs read-only from approved scope. shadow consumes separate Kafka groups/app IDs and topics. Compare logical coverage and analytical results with both validated math and earlier production only where semantic contracts coincide. Freeze routing plan epoch and reference/cohort cut for promotion. Record old and new high-water vectors, drain old authorities and flip only one publisher per semantic version. Retain replayable source/results until rollback window approved. Roll back role flags and reader versions first, restore compatible offsets/store checkpoints at agreed cut, keep already published v2 IDs immutable and mark corrections explicitly. Destructive schema operations are outside this plan. S3 consumers must pin one version and mode, with dual-read analysis isolated from serving and training.

## Traceability

PDF pages and formula IDs below refer to Prompt 3 [page trace](../quantitative-specification/SPECIFICATION_ANALYSIS.md), [math](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [inputs](../quantitative-specification/INPUT_DATA_REQUIREMENTS.md) and [FR scope](../quantitative-specification/FUNCTIONAL_REQUIREMENTS.md). Architecture components resolve to exact reuse/proposed methods in the [LLD](LOW_LEVEL_DESIGN.md).

| PDF groups → math | FR / priority | MBDC dependency | Component/class and batch | Acceptance |
| --- | --- | --- | --- | --- |
| Q01–04,Q22,Q27–29 → eligibility | FR01 P0 | Canonical metadata, tick provenance, active master and session/contract references | S1IngressProcessor/EffectiveReferenceCatalog B1 | T02 identity, unknown clocks, CAS |
| Q05–07,Q18,Q21,Q23–25 → M01–03 | FR02 P0 | Spot or matched F, exact strike/side/expiry, rates/yield mode | BlackScholesFormula/Black76Model B2 | T01 boundaries, carry equivalence |
| Q08–10,Q18,Q21–25 → M13 | FR03 P0 | Admitted bid/ask/mid and eligible lastTrade | BrentImpliedVolatilitySolver B2 | T01/T02 invalid quotes, distinct failure |
| Q03–06,Q18,Q25 → M04,M28 | FR04 P0 | Exact maturity futures, matching CE/PE and rate | FuturesAnalyticsService/ParityForwardCalculator B3 | T01/T05 exact leg/forward bands |
| Q07–08,Q19,Q21,Q23–25 → M05–12 | FR05 P0 | Aligned valuation and IV inputs | BlackScholesGreeksCalculator B2 | T01 all eight both models |
| Q12,Q19,Q22 → M17–22 | FR06 P0 | Eligible OHLC bars, schedule, actions and corrections | RealizedVolatilityService B3/B5 | T01/T07 adjacency and mode |
| Q03–04,Q18,Q22,Q25 → M30 | FR07 P0 | Valid depth and trade/volume provenance | LiquidityAnalyticsService B4 | T01/T02 zero/sentinel |
| Q09–11,Q20,Q23–25 → M15–16 | FR08 P0 | Paired immutable same-contract states | OptionPremiumAttributionCalculator B4 | T01/T07 scenarios and residuals |
| Q03,Q06,Q14–19 → M29 | FR09 P0 | Known eligible chain, quote/OI/volume and spec | ChainCutCoordinator/OptionChainSnapshotBuilder B4 | T05 coverage, partials, skew |
| Q01–04,Q12,Q18–25,Q27–29 → timing and inputs | FR10 P0 | Pins, coverage, refs and correction IDs | ShardStateStore/HistoricalJobCoordinator B1/B5 | T02/T07 replay and cutoff |
| Q09,Q13,Q19 → M24–25 | FR11 P1 | Coherent IV points and forwards | ImpliedVolatilitySurfaceBuilder B3/B4 | T01/T05 diagnostic eligibility |
| Q09,Q12–13,Q19 → M23,M27 | FR12 P1 | Comparable IV/RV samples | VolatilityAnalyticsService B3/B5 | T01/T07 cutoff and window semantics |
| Q14–20,Q26 → M28–31 | FR13 P1 | OI and multiplier, futures legs, membership if available | ExposureCalculator/FuturesAnalyticsService B3/B4 | T01/T05 units and coverage |
| Q09,Q12–13,Q26 → M26 | FR14 P1 | Observed eligible INDIA VIX | EffectiveReferenceCatalog/VolatilityAnalyticsService B3 | T02 verified identity, unavailable category |
| Q06–07 → M14 | FR15 P2 | Dividend/action and settlement conditions if needed | DEFER CRR, proposal later | T01 convergence prerequisite |
| Q13,Q19,Q27–29 → M25–26,M31 | FR16 P2 | Sufficient surface/VIX quotes and effective weights | CONDITIONAL bounded worker or defer | T01/T05/T08 gating evidence |
| Q18–23 → cadence/latency | FR17 P0 | Admitted replay, broker and sink boundaries | Role quotas/observability/benchmark B1/B6/B7 | T03/T08/T09 |
| Q14–17,Q20,Q25–29 → M27,M32 | FR18 excluded | No unauthorized inputs | S3/S4/later, B7 contract review only | T06 scope/provenance |

## Architecture risks and deliberate debt

| Risk | Likelihood/impact | Detection, mitigation and owner | Batch/gate |
| --- | --- | --- | --- |
| Numerically plausible false IV/Greeks | H/H | Independent oracles, bounds/residual/coordinate; math owner | B2/T01 |
| Stale/incorrect underlying, contract or spec after cutover | H/H | Clock/domain/generation checks and effective cohorts; ingress/ref owner | B1/T02/T05 |
| Hot NIFTY context, shard imbalance and OI fan-out | H/H | Queue/lag skew test, explicit route epoch, capped coalescing; topology owner | B1/B6 T03/T08 |
| Complex state restore, missed cut-progress markers or fenced owner commit | M/H | Slow/failure/rebalance drills, recovery readiness and published cut status; topology owner | B1/B4 T03/T05 |
| Native boundary cost and numerical drift | M/H if enabled | Identical benchmark and package evidence; math/performance owner. Defer | B6/T01/T08 |
| Heap/rocks/cache/transaction pressure | H/H | Cap nodes and per-role buffers, profile disk/GC/queue; operations owner | B6/T08 |
| Output/log/DB and archival growth | H/H | Model bytes/sample cadence, enforce quotas, approve retention and projection limits; storage owner | B4–6 T04/T08 |
| Dhan rolling/metas, post-CAS schedule and absent weight/spec coverage | H/H for affected cohorts | Input gate, no rebranding cached refs. Independent owner review of mandatory scope. No S1 changes | B1/B5 T02/T07 |
| Operational load and cost | M/H | Same artifact roles, shared infra isolated with caps, explicit promotion thresholds; deployment owner | B6/B7 T08/T09 |
| S3 schema or old/new double consumption | M/H | One consumer contract authority, stable IDs, compatibility fixtures and rollback; integration owner | B4/B7 T06 |
| Live/replay drift and leakage | H/H | Shared kernel, exact mode fixture, immutable IDs, availability and revision gates; historical owner | B5/T07 |
| DB/object/Kafka inconsistency, incomplete recovery | M/H | Separate transaction boundaries, fencing, durable receipts, manifests and outbox; storage/topology owners | B4/B5 T03/T04/T07 |
| Upstream retention outage or topic change | M/H | Versioned read adapters, alerts and explicit gap recovery; integration owner | B1/B7 T02/T09 |

### Owner and runtime conditions

Approve initial cohort, approved post-CAS effective cutoffs and reference/clock assumptions, which historical datasets may qualify as as-known, retention/storage budget and accepted latency/load by profile. Approve S3 v2 rollout/legacy retirement with independent reviewers. Verify Kafka transaction support/configuration in shared topology, populated S1 pin/export access, role isolation and measured throughput/recovery before operational claims. Native, SIMD, S2 Iceberg/Flink, expanded deployment and dealer-style estimate policies have distinct later gates. The supported first cohort can proceed with unavailable modes explicitly marked.
