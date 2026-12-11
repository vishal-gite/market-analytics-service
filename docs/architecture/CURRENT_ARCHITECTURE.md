# Current Service 2 architecture

## Managed reference control and eligibility

```mermaid
flowchart LR
    A["MBDC authenticated specification, rate and calendar reads"] --> B["QFAE reference refresh scheduler"]
    B --> C["PostgreSQL reference evidence, current lease and withdrawal"]
    C --> D["Bounded requests on existing cut admission topic"]
    D --> E["Causal attestor and Streams chain worker"]
    E --> F["Atomic Kafka chain and contract output"]
    F --> G["Immutable PostgreSQL projection"]
    C --> H["Current eligibility and term structure"]
    G --> H
    C --> I["Retryable Kafka reference withdrawal notice"]
```

The reference path applies to opted-in configured cohorts. Market triggers retain their normal Kafka scheduling. The MBDC REST reads supply present-day recorded evidence and do not establish historical calendar completeness or broker quote retractions.

## Scoped candle correction flow

```mermaid
flowchart LR
    A["MBDC candle and correction topics"] --> B["QFAE read-committed journal and routing"]
    B --> C["Shard owner validates candle predecessor"]
    C --> D["Kafka changelog retains bounded sequence gaps"]
    C --> E["Affected intraday volatility windows"]
    E --> F["Worker publishes revision or conflict"]
    G["Separate atomic chain and contract transaction"] --> H["Immutable PostgreSQL chain and contract projections"]
    H --> I["Current expiry-aware eligibility and historical reads"]
```

Ordinary quotes follow the separate chain path. Broker snapshots do not carry authority to retract quote-derived analytics; full quote correction lifecycle remains open.

The opt-in Batch 4 shadow lane connects explicit and configured automatic cuts to shard capture, bounded worker calculations, private grouped v2 output and optional PostgreSQL projection. A separate control listener attests retained Kafka input through journal, context and shard fences. Configured finalized and corrected intraday candles drive a separate realized-volatility worker. Venue-wide coverage and Service 3 production authority remain separate gates. [Current implementation](DATA_AND_EVENT_CONTRACTS.md#retained-source-prefix-contract)

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

The reviewed point-in-time path retains the caller's selection cut through valuation, surface nodes and IV history. Same-date futures need exact maturity evidence to enter Black-76. Legacy lookback returns require contiguous minute bars. The shadow topic contract retains its existing formats and scope.

Batch 3 provides reusable completed-bar estimators, implied-volatility history comparisons, and descriptive surface construction. The new point-in-time interfaces accept caller-owned histories and explicit coverage and knowledge evidence. Existing live serving remains the authority. [Calculation boundary](LOW_LEVEL_DESIGN.md#batch-3-point-in-time-calculations)

Batch 2 uses a shared pure numerical kernel for BSM, Black-76, IV trials and the eight-Greek vector. The existing serving path keeps its public authority and legacy Greek units. The new aligned-history adapter is callable independently with explicit reference evidence. [Current numerical boundary](LOW_LEVEL_DESIGN.md#current-batch-2-numerical-boundary)

Prompt 5.1 tightened continuous reference/session eligibility, replay dedup, shard admission and retained-offset startup checks. The result is still an opt-in shadow path. The [review tracker](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review) records the gaps between this path and the target calculation handoff.

## Current opt-in Batch 1 shadow path

The legacy path remains the default. The explicitly enabled shadow pipeline uses its own Kafka group, topics and changelogs.

```mermaid
flowchart LR
  M["MBDC Kafka, compatible producer schema"] --> I["Ingress and effective-dated identity"]
  R["Pinned reference manifest"] --> I
  I --> J["Canonical journal"]
  I --> D["Durable disposition"]
  J --> X["Router and deduplication"]
  X --> C["Underlying context owner"]
  X --> S["Shard input by explicit partition"]
  C --> S
  S --> O["Shard owner and changelog-backed state"]
  O --> W["Cut worker, revision heads and bounded IV history"]
  W --> K["Transactional private chain and contract topics"]
  K --> Q["Separate read-committed SQL projections"]
  Q --> A["Policy-scoped as-of and observed-prefix reads"]
  I --> P["Stage progress"]
  X --> P
  C --> P
  O --> P
```

Each processing stage has a Kafka transaction boundary. Options and their replicated context reach the same shard owner. The shadow path writes internal observations, progress, chain cuts and contract records. Legacy producers continue to own the external analytics contract. [Current contracts](DATA_AND_EVENT_CONTRACTS.md#immutable-contract-outputs-and-observed-prefixes) · [Runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)

## Current legacy path

The legacy diagram summarizes its implemented source path. The [target architecture](HIGH_LEVEL_DESIGN.md) and [LLD](LOW_LEVEL_DESIGN.md) describe later changes.

```mermaid
flowchart LR
  K["S1 Kafka"] --> I["QFAE Spring Kafka listeners"]
  A["S1 active master and calendars"] --> R["Instrument registry"]
  I --> M["In-process market state"]
  R --> M
  M --> D["V4 trigger work and local worker pool"]
  D --> N["Pricing, IV and Greeks"]
  N --> P["JDBC snapshot and outbox"]
  P --> O["analytics.* events"]
  P --> L["Redis latest projection"]
  E["QFAE REST"] --> N
```

Normalized, candle and correction events are parsed with per-topic listeners. Identity is mainly token-oriented. Timestamp alignment and quality checks gate valuation, with known fallback and correction gaps. Durable work rows support restart, while the scheduler and quote state still have process-local behavior. Kafka publication is at least once. The historical candle client uses the unpinned token API and does not establish a historical analytical job/revision pipeline.

Redis remains in the legacy market-state and serving path. The internal shadow topics described above are distinct from the currently emitted `analytics.*` shapes and the future public v2 contract. [Source navigation](../12-ai-enablement/CODEBASE_NAVIGATION.md) · [Legacy source inventory](../onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md)
