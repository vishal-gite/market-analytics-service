# AI onboarding

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

Before proposing performance work, read the [current scope decision and F2 evidence](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#pre-102a-scope-decision) and the [pre-10.2A workload](../architecture/PERFORMANCE_ARCHITECTURE.md#pre-102a-qualification-workload). Use the explicitly scoped evidence and open correctness items instead of treating a historical batch verdict as authorization.

For managed analytical corrections, follow the [retained replay and lineage contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#managed-correction-replay-and-attribution-lineage). Keep the original market capture and causal prefix separate from the later reference knowledge boundary. `ShadowReferenceRefresh` issues durable correction work and `ChainCutCoordinator` owns frozen inputs, valuation, IV history and atomic Kafka publication.

Read the [adversarial review dispositions](../11-roadmap/EXECUTION_TRACKER.md#adversarial-review-of-prompts-6-and-7) for current numerical, volatility and restart acceptance evidence.

Read the [Prompt 7 ledger](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3) before integrating a volatility or surface caller. Research inputs require explicit calendar and knowledge evidence.

Read the [Prompt 5.1 review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review) before connecting a numerical consumer. The pure alignment seam is available; the coordinated live handoff and runtime acceptance have separate gates.

For shadow implementation or review, follow the [Batch 1 traceability](../11-roadmap/EXECUTION_TRACKER.md#batch-1-traceability) and [shadow runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations). The current topology and target chain/historical processing have different acceptance gates.

Read in this order before editing:

1. [Root README](../../README.md) and [AGENTS.md](../../AGENTS.md).
2. [Project context](../onboarding/01_PROJECT_UNDERSTANDING.md).
3. [Current implementation inventory](../onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md).
4. [Mathematics and validation](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md).
5. [Current architecture](../architecture/CURRENT_ARCHITECTURE.md) and [target HLD](../architecture/HIGH_LEVEL_DESIGN.md).
6. [Frozen MBDC contracts](../integration-audit/08_INTEGRATION_AUDIT_SUMMARY_AND_READINESS.md).
7. [Service 3 output contracts](../architecture/DATA_AND_EVENT_CONTRACTS.md#public-v2-envelope).
8. [Architecture decisions](../architecture/TECHNOLOGY_DECISIONS.md).
9. [Roadmap and execution tracker](../11-roadmap/EXECUTION_TRACKER.md).
10. [Known issues](../integration-audit/07_SERVICE_2_INTEGRATION_GAP_REGISTER.md), [test gates](../architecture/TESTING_STRATEGY.md) and [affected source](CODEBASE_NAVIGATION.md).

For math edits, open the relevant golden fixture and implementation gap before deciding what to retain. For migration work, distinguish existing source from proposed method signatures. Read archive reports only when their dated runtime evidence is needed.
