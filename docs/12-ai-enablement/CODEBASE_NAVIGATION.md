# Codebase navigation

Use `CandleEvidenceControl` and `ShadowTopology.ShardOwner` for correction and daily session evidence. `VolatilityCutWork` owns immutable output and preserves the verified slot and candle lineage. See the [temporal evidence contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#candle-recovery-and-daily-session-evidence).

For R2C revisions follow ChainCut.RevisionAuthority, ChainCutCoordinator, ShadowChainProjection, and the V16 scope registry. The current view excludes scopes that lack active deployment authority. Historical and consumer-observed-prefix queries have separate guarantees.

For reference-driven eligibility, follow `ShadowReferenceRefresh`, `CausalCutControl.Admission`, V14 and the V15 live term read. Reference refresh can withhold current eligibility before a replacement is published. The reference withdrawal event and the original immutable contract serve separate consumer purposes. See the [managed reference contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#managed-reference-eligibility-and-withdrawal).

For candle correction cases, follow `MbdcObservationDecoder` to `ShadowTopology.ShardOwner` and `VolatilityCutWork`. For quote-derived revisions, inspect `ChainCutCoordinator` and `LiveIvHistory` independently. Current contract eligibility is exposed through V13; V12 retains the original immutable payload and observed-prefix evidence. See the [event contracts](../architecture/DATA_AND_EVENT_CONTRACTS.md#candle-correction-authority-and-current-contract-eligibility).

For immutable contract queries, inspect `ShadowChainProjection.materializeContract` and V12. For deterministic IV evidence and cache retirement, inspect `LiveIvHistory.evaluate`, `LiveIvHistory.retired`, and the worker's bounded sweep in `ChainCutCoordinator`. [Consumer contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#immutable-contract-outputs-and-observed-prefixes)

Prompt 9 starts at BrokerCutAttestor, CausalCutControl, CutCapture, ChainCutCoordinator and VolatilityCutWork. The [retained source prefix contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#retained-source-prefix-contract) separates broker-visible evidence from exchange completeness.

For the Batch 4 shadow lane, follow `ShadowTopology.CutCapture`, `ChainCutCoordinator.worker`, `ChainCutAnalytics.calculate` and `ShadowChainProjection.materialize`. Their [architecture](../architecture/LOW_LEVEL_DESIGN.md#batch-4-shadow-worker-boundary) identifies connected behavior and open source-completeness gates.

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

Batch 3 starts with `PointInTimeVolatility.calculate`, `PointInTimeIvHistory` and `PointInTimeSurface`. Read the [current calculation boundary](../architecture/LOW_LEVEL_DESIGN.md#batch-3-point-in-time-calculations) and [review ledger](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3) before adding a live or historical caller.

For Batch 2 begin with `pricing.blackscholes.BlackScholesFormula`, `pricing.iv.BrentImpliedVolatilitySolver`, and `pricing.service.AlignedOptionValuation`. These own the shared math, inversion and input-quality boundary respectively. [Numerical conventions](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md#batch-2-executable-conventions) · [Reproduction](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md#batch-2-reproduction)

For Batch 1 start with [`ingestion.shadow`](../../src/main/java/com/qfae/ingestion/shadow). Read `MbdcObservationDecoder.decode` with `ReferenceSnapshot.resolve`, then `ShadowTopology.build`, `RoutingPlan` and `ShardHistory`. The [LLD](../architecture/LOW_LEVEL_DESIGN.md#current-batch-1-shadow-implementation) maps the methods and stores. The [shadow tests](../../src/test/java/com/qfae/ingestion/shadow) cover fixture decoding, task routing and selected real Kafka behavior. Keep legacy math and external publication on their current paths until the corresponding batch is authorized.

| Area | Existing source anchors |
| --- | --- |
| Kafka input | [NormalizedTickConsumer](../../src/main/java/com/qfae/ingestion/consumer/NormalizedTickConsumer.java) `processRecord`, [MarketEventEnvelopeDeserializer](../../src/main/java/com/qfae/ingestion/deserializer/MarketEventEnvelopeDeserializer.java) `deserializeEnvelope` |
| Metadata, state and alignment | [InstrumentMasterSnapshotClient](../../src/main/java/com/qfae/instrument/client/InstrumentMasterSnapshotClient.java), [InstrumentMasterHealthIndicator](../../src/main/java/com/qfae/instrument/service/InstrumentMasterHealthIndicator.java) `health`, [InMemoryMarketStateStore](../../src/main/java/com/qfae/marketstate/store/InMemoryMarketStateStore.java), [MarketSnapshotBuilder](../../src/main/java/com/qfae/synchronization/service/MarketSnapshotBuilder.java) |
| Models | [BlackScholesFormula](../../src/main/java/com/qfae/pricing/blackscholes/BlackScholesFormula.java) `prepare`, `Prepared.price`, `Prepared.evaluate`, [Black76Model](../../src/main/java/com/qfae/pricing/black76/Black76Model.java) `calculateUnroundedPrice`, [Brent solver](../../src/main/java/com/qfae/pricing/iv/BrentImpliedVolatilitySolver.java) `solve`, [Greeks](../../src/main/java/com/qfae/greeks/calculator/BlackScholesGreeksCalculator.java) `calculateAnalytical` |
| Scheduling and publication | [Trigger coordinator](../../src/main/java/com/qfae/analytics/trigger/AnalyticsTriggerCoordinator.java), [publication transaction](../../src/main/java/com/qfae/publishing/service/AnalyticsPublicationService.java), [outbox worker](../../src/main/java/com/qfae/publishing/service/AnalyticsOutboxPublisher.java), [REST controller](../../src/main/java/com/qfae/api/controller/AnalyticsController.java) |
| History and corrections | [Token candle client](../../src/main/java/com/qfae/instrument/client/MarketDataHistoricalCandleClient.java) `fetchCandles`, [correction handler](../../src/main/java/com/qfae/ingestion/handler/CandleCorrectionEventHandler.java) `handle`, [realized volatility state](../../src/main/java/com/qfae/volatility/realized/RealizedVolatilityService.java) |
| Existing verification | [Pricing oracle tests](../../src/test/java/com/qfae/pricing/service/IndependentOptionBenchmarkTest.java), [ingress fixture tests](../../src/test/java/com/qfae/ingestion/deserializer/Service1EventContractDeserializerTest.java), [outbox recovery](../../src/test/java/com/qfae/publishing/service/AnalyticsOutboxPublisherRecoveryTest.java) |

[Proposed class and method contracts](../architecture/LOW_LEVEL_DESIGN.md) are design artifacts. Find source callers with `rg` before reusing or removing a path.
