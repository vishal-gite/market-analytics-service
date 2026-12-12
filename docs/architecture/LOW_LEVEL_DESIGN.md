# Service 2 low-level design

## Certified chain authority

The coordinator holds the retained exact-market head per scope and policy. It compares the authorized predecessor and evidence knowledge boundary before accepting a correction. The output keeps the authority digest and the immutable chain and contract predecessor event IDs. Successors can have a later knowledge boundary on the same market cut. Semantic revision hashing excludes the operational predecessor event ID. The applied SQL history is immutable, and the single-successor constraint prevents competing branches.

Managed acquisition reads a bounded provider-qualified MBDC batch with separate rate and expiry-session evidence. A valid newer observation and effective date with unchanged specifications, session and assumptions can keep its IV comparison history. V17 records known corrections along with the withdrawal. Historical corrections rotate the IV history and carry forward unaffected samples whose rate lineage is known.

## Managed reference processing

`ShadowReferenceRefresh` uses the runtime's already parsed manifest and schedules one configured cohort per invocation on its own scheduler. It authenticates with the existing service token, enforces response, timeout and cohort limits, and uses an evidence lease with a transactional scope head. It refuses older rate or spec revisions and equal-authority conflicting content. Publishing a corrective request acquires a thirty-second SQL lease; the scope remains fenced while a matching eligible projection is missing. The same reference transaction records superseded or unavailable state and an immutable withdrawal intent, and the publisher retries by stable scope and evidence ID.

`CausalCutControl.Admission` binds current reference evidence outside Streams. `ChainCutCoordinator` retains managed replay inputs in the existing five-minute revision store and evaluates verified corrections in ascending market order within its bounded work limit. It reuses `ChainCutAnalytics` for pricing, and passes the actual corrected predecessor valuation to attribution. `LiveIvHistory` keys samples by reference-history identity and policy, filters invalidated dependency evidence and reuses the independent prior-only comparator. See the [lineage contracts](DATA_AND_EVENT_CONTRACTS.md#managed-correction-replay-and-attribution-lineage) for coverage and read boundaries.

A reference-triggered request can share one exact cut with up to 16 configured compatible expiries of the same underlying, venue and cadence. A missing sibling is omitted from scheduling. Current term assembly still requires the complete requested expiry set.

## Bounded candle evidence and daily volatility

The private candle evidence control listener retrieves bounded outbox or calendar evidence and forwards replies to the owning shard. The shard uses the original correction anchor, the local comparison window and current knowledge time. Daily source and resolution use a 64-day store, a maximum of 32 trading slots and exact verified calendar coverage. Intraday windows retain their existing seven-day store and fixed-duration adjacency. Neither computation fetches HTTP inside a Streams task.

## Retained candle revision processing

`ShadowTopology.ShardOwner` owns the committed candle and its bounded pending sequence gaps. It compares the numerical before image without treating decimal scale or candle generation time as a financial change. It records `DEFERRED_CORRECTION` at initial staging, and emits a `shard-correction` disposition when a predecessor permits reevaluation. An unresolved gap or overflow needs source replay or reconciliation. Conflict wins over choosing an arbitrary equal-sequence branch.

`VolatilityCutWork` keeps a slot evidence vector in `live-volatility-revisions-v2`. The worker refuses regressions, incomparable replacements and identical repeats. It forwards the successor and updates the head within one Streams transaction. `ChainCutCoordinator` isolates live midpoint history by scope, contract and calculation policy, and `LiveIvHistory` withholds on conflicting immutable valuation content.

`ChainCutCoordinator.prepare` assembles a bounded publication set from the final chain envelope. The retained revision head supplies the actual predecessor event for each contract. Encoding and size checks complete before forwarding. The coordinator's `LiveIvHistory` store holds at most the configured sample limit per contract and retained history key. SQL V10–V12 read immutable chain and contract records with explicit policy and temporal bounds. [Lifecycle contract](DATA_AND_EVENT_CONTRACTS.md#contract-lifecycle-and-as-of-reads)

The shadow cut worker emits a `ContractCutObservation` for each available leg after accepting a chain revision. The contract sink, chain sink and revision-head update run on the same Streams task. Partition keys and epoch-pinned topic IDs are explicit. Context fan-out serializes one immutable routed payload per input and forwards it with each shard's route key. The SQL projector remains a separate, bounded read-committed consumer. [Contract](DATA_AND_EVENT_CONTRACTS.md#contract-level-shadow-observations-and-revision-reads)

## Prompt 9 control planes

CausalCutControl runs BrokerCutAttestor off the Streams hot path. It checks source, journal, context and shard fences in sequence before dispatching a certified request. CutCapture verifies shard progress and takes bounded newest-first snapshots. Request registration and terminal lifecycle are Kafka-transactional in their respective tasks. Capture replay moves only diagnostic prefixes forward when input content agrees. Conflicts retain explicit dispositions.

Shard tasks own dirty quote refresh slots and the selected intraday candle revision store. VolatilityCutWork receives immutable windows, invokes PointInTimeVolatility and emits a separate shadow family with predecessor lineage. ChainCutCoordinator owns short-lived same-cut repair heads. ShadowChainProjection accepts V8 lineage within one JDBC transaction. These work stages have separate Kafka partitions but still share the current JVM and worker thread pool.

## Batch 4 shadow worker boundary

```mermaid
flowchart LR
  M["MBDC normalized market observations"] --> S
  Ref["MBDC authenticated batch, rate and calendar"] --> A["Managed reference evidence and lease"]
  A --> R
  S["Transactional shard history"] --> C["CutCapture"]
  R["Automatic cut and broker prefix proof"] --> C
  A --> D["PostgreSQL withdrawal intent"]
  T["Certified correction with retained predecessor"] --> C
  C --> W["Private Kafka cut work by scope"]
  W --> K["ChainCutCoordinator worker"]
  K --> N["ChainCutAnalytics and existing kernels"]
  N --> V["Kafka transaction: chain, contracts and state"]
  K --> X["Compact withdrawal if replacement is unavailable"]
  X --> V
  V --> P["Read-committed immutable SQL projections"]
  D --> Q["Current eligibility via V16 and reference lease"]
  P --> Q
  P --> H["Analytical as-of and observed-prefix queries"]
```

`ReferenceSnapshot.cohort` selects an effective configured universe. `CutCapture` reads at most 32 option histories per participating shard and records the retained shard-topic position. That position does not prove original-source completeness. `ChainCutCoordinator.worker` uses durable pending, completion and prior valuation stores. It closes on observed shard contributions or timeout and flags incompatible duplicate captures. Capture and worker each commit offsets with that stage's records and state in Kafka Streams EOS v2. The private cut work stage isolates numerical calculation from quote admission.

`ChainCutAnalytics.calculate` reuses aligned valuation, parity, IV, surface and microstructure. Bounded ATM scenarios and comparable prior/current ATM endpoints use `PremiumAttribution`. Cut capture is bounded by local contract count times retained quote history. Cohort reduction scans selected legs, followed by O(n log n) surface construction and ordering. Shadow tasks retain one small prior ATM valuation per manifest scope. The current coordinator supports a certified correction for a retained market cut and managed reference withdrawals. Historical candle recovery and dependency-specific IV sample replacement remain open.

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

## Batch 3 point-in-time calculations

```mermaid
flowchart LR
  J["Retained original and corrected observations"] --> W["PointInTimeVolatility"]
  S["Verified slots, dataset revision and cuts"] --> W
  A["Eligible aligned option valuations"] --> I["PointInTimeIvHistory"]
  A --> V["PointInTimeSurface"]
  C["One model, reference generation and market cut"] --> V
  V --> T["Bracketed total-variance interpolation"]
```

`PointInTimeVolatility.calculate` selects revisions by expected slot, provider-qualified identity and the caller's market/knowledge cuts. It rejects incomplete coverage and conflicting winning revisions. The shared estimator classes own the formulas. `PointInTimeIvHistory` carries inversion status, conditioning, source identity, expiry, observed time and analytical availability. `PointInTimeSurface.build` uses conditional OTM wings with fixed-coordinate Delta interpolation, then `between` interpolates total variance at common forward log-moneyness. These bounded calculations work on caller-owned observations. Chain assembly, archival read wiring and job execution remain later responsibilities.

`realized-window-v2` preserves the raw return sum for a verified shortened final slot and suppresses fixed-frequency annualized values. `observed-slices-v2` carries solver evidence through market-calibrated nodes, retains inspectable observed anomalies, and gates interpolation on price consistency and reference compatibility. `european-lognormal-v3` identifies the narrow-width correction and nonlinear IV conditioning contract. Shadow processing continues to stop at durable dispositions and retained state. The calculation boundary accepts explicitly selected histories.

## Current Batch 2 numerical boundary

```mermaid
flowchart LR
  H["Caller-owned shard histories"] --> A["AlignedOptionValuation selects and validates"]
  R["Explicit expiry, rate and yield evidence"] --> A
  A --> K["BlackScholesFormula.Prepared"]
  A --> IV["Brent inversion by eligible premium source"]
  IV --> K
  K --> O["Price and raw eight-Greek vector"]
  IV --> C["Market-calibrated repricing diagnostics"]
```

`BlackScholesFormula.prepare` fixes model coordinate, discounted notionals and log-moneyness. `Prepared.price` is the scalar path for repeated volatility trials. `Prepared.evaluate` returns one price, limit/extrinsic semantics, a numerical status and an interior Greek vector. `BrentImpliedVolatilitySolver.solve` reuses prepared state during iteration. `AlignedOptionValuation` passes explicit valuation and knowledge cuts; it leaves topology scheduling and publication to their existing owners. Its raw output carries the original canonical observations, terms, formula version and distinct calibration and independent-volatility fields. Legacy pricing and Greek adapters use the shared pricing formula and preserve existing unit conventions.

The reviewed option alignment entry point is `ShardHistory.alignOption`. It requires an otherwise aligned pair with the correct canonical underlying and a spot or matching-maturity future. It consumes explicit selections made with event and knowledge cuts. The live shadow chain worker reuses this input-validation seam for aligned valuations. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Current Batch 1 shadow implementation

The [shadow package](../../src/main/java/com/qfae/ingestion/shadow) contains these components. Later sections document the target.

| Component | Methods, state and ownership |
| --- | --- |
| `ShadowConfiguration` and `ShadowRuntime` | Bind isolated settings, build the manifest fingerprint and check topic metadata and retention before startup. `start` installs telemetry and restore callbacks. `stop` closes the client. |
| `MbdcObservationDecoder.decode` | Validates wire type, payload, source key and independent clocks. Resolves binding locally and returns a typed canonical observation or redacted disposition. |
| `ReferenceSnapshot.resolve` | Requires a unique provider-qualified effective mapping with known-at evidence and checks expiry and venue session. The task only reads immutable reference data. |
| `RoutingPlan` | Computes the option shard from underlying, expiry and floor strike bucket. `validateReferences` checks placement and replicated state bounds. |
| `ShadowTopology.build` | Creates four Processor API subtopologies. Stage-local epoch stores pin the fingerprint. Journal and routed records carry it across stages. |
| `Router.apply` and `ContextOwner.process` | Deduplicate event IDs, route options and distribute spot/futures observations to the pre-indexed shard set. Each context record carries its context-topic coordinate. |
| `ShardOwner.apply` and `ShardQuoteStore` | Own per-observation quote rows, a bounded count per shard instrument, and per-frame, per-bucket candle revisions. The ordered row key supports oldest-row eviction without reserializing the timeline. Rows retain routed context coordinates. A decision and input position accompany each committed update. |
| `ShardHistory.select` and `align` | Apply a market cut, known-at cut, freshness and skew policies. Return the selected observation and explicit failure reasons. |

```mermaid
sequenceDiagram
  participant Source as MBDC topic
  participant Ingress as Ingress task
  participant Journal as Canonical journal
  participant Router as Router task
  participant Shards as Shard topic
  participant Owner as Shard owner
  Source->>Ingress: Raw record and source coordinate
  alt Validation and identity binding succeed
    Ingress->>Journal: Canonical v1 and ingress progress
    Journal->>Router: Read committed
    Router->>Shards: Option route or context-owner fan-out
    Shards->>Owner: Versioned routed observation
    Owner->>Owner: Commit state and progress
  else Malformed or unresolved
    Ingress-->>Source: Commit source offset with disposition and progress
  end
```


**TARGET — proposed design and migration.** Class tables identify existing source separately.

Package names are under `com.qfae`. Existing classes retain their names unless a replacement is identified. Interfaces below are contracts for implementation, with Java types illustrative where field semantics are defined in [event contracts](DATA_AND_EVENT_CONTRACTS.md). Reuse Prompt 3 [gap analysis](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md) for full method evidence.

## Roles, entry points and state

| Package / classes | API or method contract | Ownership, failure and reuse |
| --- | --- | --- |
| `ingestion`: MarketEventEnvelopeDeserializer, NormalizedTickDeserializer and candle/correction deserializers; add S1IngressProcessor | `decode(RawRecord): DecodeOutcome`; `route(VerifiedObservation, RoutingPlan): RoutedRecords` | Pure validation retains all relevant fields and raw references. Kafka task owns ingress logical duplicate state. Typed invalid/unmapped results go to retry or quarantine. Reuse schema and trace checks; remove L1/Redis dedup as source of durability after cutover. |
| `instrument`: InstrumentRegistryService, InstrumentMasterSnapshotClient, MarketDataCalendarClient; add EffectiveReferenceCatalog | `resolve(SourceIdentity, eventAt, knownAt): Resolution`; `contractSpec(InstrumentId, effectiveAt, knownAt)`; `calendar(ContractId, sessionDate)` | Registry generation is immutable and published through control records. Keep versioned known/effective intervals and provider binding, exact revision and assumptions. Fetch/validate off numerical path; unsupported historical metadata returns unavailable. |
| `marketstate`: replace authoritative InMemoryMarketStateStore/RedisMarketStateStore with ShardStateStore | `apply(RoutedObservation): StateChange`; `select(DependencySet, Cutoff): Selection` | Owner task writes sharded state only. Bounded sorted rings keyed by logical contract + source version; quote side/depth, OI, volume and bar identities tracked separately. Latest cache facade remains optional. Old stores serve compatibility only until Batch 6 retires token-first route. |
| `synchronization`: MarketSnapshotBuilder, UnderlyingOptionAligner, SpotFuturesAligner, OptionChainAligner | `align(SelectRequest, StateView, AlignmentProfile): AlignedSnapshot` | Pure selection. Explicit incomplete, stale, skewed or provisional result; schedule retry on new relevant state. No blocking reads inside math. Capture stable input refs, quality and cut. |
| `qfae.trigger`: replace AnalyticsTriggerCoordinator dispatch with DependencyScheduler, ContextRouter and ChainCutCoordinator | `onChange(StateChange): WorkIntents`; `onSlot(Slot): WorkIntents`; `assemble(CutSpec, List<ShardPartial>): ChainInput` | Reuse trigger configuration and bounded selection concept. V4 trigger repository remains legacy only. Transactional state owns pending epochs, dirty sets and delayed retries. Task input/output includes version; fenced stale work cannot publish over newer or duplicate results. |
| `publishing`: AnalyticsPublicationFacade, AnalyticsPublicationService, AnalyticsOutboxRepository, AnalyticsOutboxPublisher; add StreamResultPublisher and LatestProjectionConsumer | `emit(AnalyticalObservation): OutputRecord`; `applyBatch(DurablePrefix): ProjectionReceipt` | Live Kafka processing commits results in Kafka. Preserve JDBC+outbox for DB-originated manifests and authorized legacy/API path where DB transaction owns publication. Project accepted result identity to Timescale; update Redis asynchronously. |
| `historical`: add ResearchRevisionClient, HistoricalJobCoordinator, HistoricalShardWorker, AnalyticalManifestRepository | `submit(ReplaySpec, idempotencyKey): JobRef`; `claim(worker,lease): ChunkLease`; `run(ChunkLease, PinnedInputs): PartReceipt`; `publish(JobRef): ManifestRef` | REST/presigned I/O on bounded executor, local sorted/deduped windows, SQL atomic fenced lease completion. Cancellation/retry/resume; no visibility before complete immutable manifest or explicit partial research revision. |
| `api`: AnalyticsController and new historical endpoints | `getLatest(InstrumentId)`, `getChain(ChainKey)`, `submitReplay(ReplaySpec)`, `getJob(JobId)`, `getDataset(DatasetId, revision)` | Scoped reads from projection or sealed manifest. Existing token endpoints resolve current validated mapping. Explicit POSTs may request owner work and return 202 with status; never write from API process-local state. |

## Numerical interfaces

All kernel inputs validated before execution. Primitive `double` for transcendental price/Greek/variance, bounded primitive buffers for batch reduction, compensated or stable deterministic accumulation for sums, and strictly ordered iteration where reproducibility requires it. Canonical monetary fields at wire and persist use decimal/scale with explicit conversion. Integer ticks only for a verified exact lattice; quantities stay exact integer with overflow detection. No CDF approximation accepted without tail tests. Use high precision only in independent reference checks. Keep unrounded kernel value separate from display/tick rounding. Kernel package imports no Spring/HTTP/Redis/Kafka/database or clock. Existing model components may be Spring wrappers around one implementation.

| Domain / planned signatures | Existing code and correction | Input/output, memory and tests |
| --- | --- | --- |
| `pricing` `price(ValuationInput,double): PriceResult`; `priceBatch(ValuationSoA, ResultBuffer)` after need | BlackScholesMertonModel, BlackScholesFormula, Black76Model, ForwardPriceResolver. Retain interior formulas; replace silent sigma floors and rounded internal forward. | Immutable model/type, x/K/T/r/q and declared σ source. Return unrounded model price, spot and discounted-bound intrinsic, validity. P0 independent bounds/parity and carry-equivalence tests. |
| `pricing.iv` `solve(ValuationInput, PremiumObservation, SolverPolicy): IvResult` | BrentImpliedVolatilitySolver, ImpliedVolatilityBoundsValidator. Keep algorithm, repair endpoint/cap/iteration/price error handling. | Per-side result with convergence, residual, bracket and conditioning. Base valuation inputs do not depend on successful inversion. Crossed/stale/absent rejected upstream. |
| `greeks` `evaluate(ValuationInput,double,GreeksConvention): GreekVector` | BlackScholesGreeksCalculator and named calculators; share price intermediates, add three Greeks, preserve model-coordinate tags. | Eight raw values, optional scaled fields and applicability. Test both models/sides, near-expiry limits and independently differenced derivatives. |
| `volatility` `realized(EligibleBars,WindowPolicy): VarianceResult`; `surface(ChainInput,SurfacePolicy): SurfaceResult` | LogReturnCalculator, realized estimators, RealizedVolatilityService, ImpliedVolatilitySurfaceBuilder, risk reversal/butterfly/term structure; fix missing bars, YZ zero and invalid log-moneyness. | Per-cadence windows, explicit prior close and continuity, deterministic rolling sums; surface freezes one generation and calibrated/interpolated flags. Bounded periodic work in expensive lane. |
| `futures` `basis(AlignedFutures): FuturesResult`; `parity(OptionPair,Discount): ForwardBand` | FuturesBasisCalculator, AnnualizedBasisCalculator, ImpliedCarryCalculator, FuturesAnalyticsService, InterExpirySpreadCalculator; add ParityForwardCalculator. | Simple/log separately, observed and derived forward separate. Option pair stays within one shard; compare bands before aggregation. |
| `optionchain` `partial(ChainCutSpec,ShardView): ChainPartial`; `reduce(CutSpec,Partials): ChainResult` | OptionChainSnapshotBuilder, StrikePairingService, OiPcrCalculator, VolumePcrCalculator, MaxPainCalculator and completeness evaluator. | Expected/observed identities, sufficient statistics, ordered strikes and quality. PCR reduce counts, never means of shard ratios. Max Pain folds sorted OI strike data, does not average shard minima. |
| `liquidity` `measure(DepthSnapshot,QuotePolicy): LiquidityResult` | LiquidityAnalyticsService and spread/depth calculators. Keep weighted microprice math; enforce consistent locked/crossed and missing-field policy. | Constant work over ≤5 levels, quote age explicit, volume reset baseline maintained by owner. No DB on per-tick path. |
| `exposure` `measure(EligiblePositions,GreekVectors,ExposureConvention): ExposureResult` | New calculators reuse Greeks and typed quantity conversion. | Gross strike/expiry totals, null missing OI/units, explicit signed scenario confidence, P1. Exact reproducibility by ordered inputs. |
| `attribution` `reprice(ValuationInput,Shocks): ScenarioResult`; `attribute(PairedStates,AttributionPolicy): AttributionResult` | New OptionPremiumAttributionCalculator reuses price/Greek kernels. | Exact, selected/full Taylor identity, components, approximation and market residual. Two coherent states or invalid result; no inferred flow. |

```mermaid
classDiagram
  class MarketSnapshotBuilder {
    align(SelectRequest, StateView)
  }
  class DependencyScheduler {
    onChange(StateChange)
    onSlot(Slot)
  }
  class OptionPricingKernel {
    price(ValuationInput, volatility)
  }
  class GreekCalculator {
    evaluate(ValuationInput, volatility)
  }
  class IvSolver {
    solve(ValuationInput, PremiumObservation)
  }
  class HistoricalShardWorker {
    run(ChunkLease, PinnedInputs)
  }
  DependencyScheduler --> MarketSnapshotBuilder
  DependencyScheduler --> OptionPricingKernel
  DependencyScheduler --> GreekCalculator
  IvSolver --> OptionPricingKernel
  HistoricalShardWorker --> OptionPricingKernel
  HistoricalShardWorker --> GreekCalculator
```

## Scheduling and consistency

1. Task records are serial by physical partition on owning stream thread. Locks cannot span partitions. Route through an immutable plan mapping logical shards to explicit partitions, with topic partition count and `topologyEpoch` in contract. Canonical underlying ownership precedes context routing. Relate futures by expiry and known-at contract terms. Use epoch migration with new topic partition count, shadow build, restore cut and exclusive output authority; no in-place repartition that breaks state association.
2. Update context/quote state by eligible observation time and source identity, retaining bounded out-of-order history. Each tick changes facts immediately; dirty latest candidates are version-keyed, bounded and may coalesce. Work scheduling can use logged output-affecting timer commands. Persist schedule slot, context and candidate signatures in transactional state. Replay input alone cannot reproduce live scheduling decisions unless logged commands/selected observation references are replayed too.
3. Calculate microstructure on eligible depth change, premium/IV on approved quote or valuation-state change, and time/carry on recorded configured slots or effective reference changes. Underlying/futures change marks affected option shards dirty. OI/volume-only changes update aggregation; Greeks need not recompute unless exposure requires newer approved vector. Candle completion updates volatility windows; correction invalidates affected window by bucket/version and pin. Session/spec changes expire/rebind state. Surface refits trigger on fresh full eligible generation and price/variance thresholds; no undocumented Taylor shortcut.
4. The chain coordinator emits `CutSpec(cutId,cutoff,knowledgeCut,universeVersion,refVersion,contextSnapshotId,shardSet,routeEpoch,deadline)` and persists collect state. Router propagates sequenced source-partition progress/control markers to affected shards. A shard seals only after relevant markers establish routing progress to the requested vector, records its actual processed offsets and chooses inputs with eventAt and availability ≤ cut. All shards must report the same cut and generation, with partitions missing at deadline named. A Kafka offset cut does not certify exchange completeness or prevent later event-time arrivals; late eligible observations require a separate revision. Reject conflicting partial versions or finalization after deadline unless explicit replacement. Multi-expiry surfaces combine compatible generations.
5. Initial in-memory bounds: 5,000 admitted live contracts/node, ≤64 ordered quote updates per contract or 10s (whichever evicts first), 2,000 control/backlog work items per task and 256 in-flight expensive/incoming jobs per worker JVM. Cap serialized bytes separately. Expiry/source expiry tombstones managed by logged control commands, with bounded previous versions and cold recovery. Limits are first benchmark inputs and may be revised; observe evictions and return unavailable on lost coverage. Context and daily bars have separate configurable window sizes sized by supported estimator. Historical bulk pre-roll must be explicit.
6. Dedicated topics and processor instances isolate expensive surfaces/scenarios from hot state; immutable work payload pins input slice or sealed manifest with referenced version. Keep compile-time pure kernels shared. Cap work per poll/slot (start ≤64 contracts then yield and persist continuation). Long CPU jobs split by stable chunk or run on bounded worker/executor and send result intents through a permitted transactional handoff; no asynchronous calls into task state from foreign threads. Deadline/supersession rechecked at publication. Rebalance restores work from log, not from pending futures.

### Partition cut protocol

Implement progress markers as data in the same transactional routing stage that writes the affected shard records. An ingress marker identifies a committed source partition and its next-offset prefix after each earlier record has a disposition, including durable quarantine. The router carries an observation journal coordinate and emits progress for every relevant route, including idle routes on heartbeat. Any context owner emits its marker only after applying that source prefix and routing versions to the affected shards. A shard tracks prefixes by source and routing stage and can seal a CutSpec only when both quote and context progress meet its explicit vector. Unresolved required instruments and timed-out progress remain missing evidence. A late older observation with a coordinate beyond the cut remains outside that generation; a later correction can supersede it with a new generation. Pin the selected contexts and source coordinates in persisted lineage. Test idle, delayed, aborted, dropped-marker and skewed route scenarios. Any dedup indexed by source offsets must handle numeric gaps from aborted transactions.

### Initial temporal profile

≤1s matched-leg skew, depth ≤3s, spot ≤5s for startup liquid cohort tests. LTP ≤5s only if owner enables, genuine last-trade clock present, inside eligible quotes. Rates by effective and known timestamp, staleness by series policy; versioned rate assumptions distinct from observations. Re-evaluate on data arrival or logged time progression. Incomplete chain has coverage count and cut reason. Silent future-based backfill is barred.

```mermaid
sequenceDiagram
  participant K as Input partition
  participant S as Shard state owner
  participant M as Pure kernel
  participant C as Coordinator
  K->>S: Observation / context version
  S->>S: Validate, select aligned snapshot
  S->>M: Immutable eligible inputs
  M-->>S: Values and numerical status
  S-->>K: Commit output and state with input offset
  C->>S: CutSpec and expected routing progress
  S-->>C: Same-cut partial or named missing inputs
  C->>C: Merge eligible partials, seal once per cut
```

## Migration seams

Add normalized and versioned types adjacent to existing models. Shadow new consumer groups, dedicated topic namespace and schema, observe source-equivalent counts. Move valid cohorts separately. Compare current outputs where mathematical contract agrees; document intentional corrections from Prompt 3. Switch one authoritative publisher per schema/topic and validate consumers before redirect. Keep backwards projection with legacy IDs only where mapping is lossless. Retire old in-memory/Redis authority and duplicate formulas after coverage and rollback criteria hold. Existing migrations remain historical. Add vetted migrations only within approved implementation batches. [Rollout](IMPLEMENTATION_ROADMAP.md) · [Test gates](TESTING_STRATEGY.md)
