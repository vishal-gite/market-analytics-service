# Current Service 2 architecture

The diagram describes the extracted source, not verified deployment behavior. The [proposed architecture](HIGH_LEVEL_DESIGN.md) and [LLD](LOW_LEVEL_DESIGN.md) describe later changes.

```mermaid
flowchart LR
  K["S1 Kafka"] --> I["S2 Spring Kafka listeners"]
  A["S1 active master and calendars"] --> R["Instrument registry"]
  I --> M["In-process market state"]
  R --> M
  M --> D["V4 trigger work and local worker pool"]
  D --> N["Pricing, IV and Greeks"]
  N --> P["JDBC snapshot and outbox"]
  P --> O["analytics.* events"]
  P --> L["Redis latest projection"]
  E["S2 REST"] --> N
```

Normalized, candle and correction events are parsed with per-topic listeners. Identity is mainly token-oriented. Timestamp alignment and quality checks gate valuation, with known fallback and correction gaps. Durable work rows support restart, while the scheduler and quote state still have process-local behavior. Kafka publication is at least once. The historical candle client uses the unpinned token API and does not establish a historical analytical job/revision pipeline.

The **TARGET** Kafka Streams and sharding diagrams are in [HLD](HIGH_LEVEL_DESIGN.md) and [LLD](LOW_LEVEL_DESIGN.md). Redis is currently used by market-state and latest-value adapters. It is a planned rebuildable projection in the target. The proposed v2 contract is separate from currently emitted `analytics.*` shapes. [Source navigation](../12-ai-enablement/CODEBASE_NAVIGATION.md) · [Current source inventory](../onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md)
