# 03 Instrument identity and temporal contract

```mermaid
flowchart LR
  A["Broker master and provider identifier"] --> B["S1 provider mapping and canonical instrument"]
  B --> C["Live envelope canonical ID plus numeric token"]
  C --> D["S2 token DTO and active master registry"]
  D --> E["Quote state and versioned derivative key"]
  E --> F["Spot, futures and option alignment"]
  F --> G["Pricing, Greeks and persisted outputs"]
  B --> H["Historical mapping coverage and canonical archive rows"]
  H --> I["Revision-scoped query by canonical instrument"]
```

## Identity

S1 `CanonicalInstrumentIdGenerator` derives a canonical ID from normalized contract identity. `JdbcProviderInstrumentMappingRepository` persists provider and provider-instrument identifiers, mapping versions, effectiveFrom/effectiveTo and mapping status. `CanonicalInstrumentMappingServiceImpl.resolveCanonicalId` evaluates as-of identity and `resolveMappingCoverage` checks effective intervals across ranges. `CanonicalInstrumentIdResolver` serves current live mappings. Wire canonical ID may be unresolved. Correction dispatch resolves the current cache for an old bucket, so its envelope identity requires temporal validation. Treat provider-scoped identity, current master version and canonical contract identity separately.

S1 instrument reads under `/api/v1/instruments` expose `GET /master/active`, `/token/{instrumentToken}`, `/symbol/{tradingSymbol}`, `/derivatives/expiries?underlying=` and `/derivatives/chain?underlying=&expiry=`. `InstrumentController` returns active snapshot data and no mapping-interval or spec-history read. Bootstrap joins these through `InstrumentMasterSnapshotClient` and `MarketDataInstrumentClient`. `InstrumentRegistryService.resolveLiveTickInstrument` selects from current master; `InstrumentVersionRegistry` retains versioned local catalog metadata. Options use exchange/underlying/expiry/normalized strike/CE-PE; futures use exchange/underlying/expiry; spot uses exchange/underlying symbol. Local `canonicalBusinessKey` includes master version and `canonicalDerivativeKey` represents local contract terms. Neither is the upstream canonical UUID. No historical remap should be inferred from symbol equality or an active token hit.

| Surface | Existing primary identity | Migration implication |
| --- | --- | --- |
| Registry/state | Numeric-token maps in InMemoryInstrumentRegistry and InMemoryMarketStateStore, with secondary symbol/derivative maps. Chain members indexed by token. | Carry resolved upstream identity and provider; guard token reuse and version transitions before state admission. Distinguish listing/lot change from contract identity. |
| Redis | Quote key `analytics:state:quote:<token>` and separate derived/snapshot keys. | Version or invalidate old cache namespace and prevent warm-start cross-binding. |
| DB and trigger | V1 snapshot tables use token for contract-local rows; V3 adds identity/provenance columns; V4 queue PK uses token/master version/derivative key. | Preserve existing historical rows and add compatible identity/lineage mapping for outputs and work. Do not silently relabel old token rows. |
| Kafka and REST | Input keys are opaque in S2. Output partition defaults underlying symbol else token. REST preserves explicit token paths. | Maintain current entry points during compatibility transition. Version output identity separately from partition routing. |
| Dedup | L1/Redis UUID event key; output deterministic IDs and outbox keys vary by result. | Keep delivery dedup independent from contract identity. Add correction/revision logical identities where appropriate. |

[S1 mapping service](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentMappingServiceImpl.java), [S1 instrument controller](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/instrument/controller/InstrumentController.java), [S2 identity](../../src/main/java/com/marketanalytics/instrument/model/InstrumentIdentity.java), [S2 state](../../src/main/java/com/marketanalytics/marketstate/store/InMemoryMarketStateStore.java).

## Clocks and input alignment

| Clock | Contract and current behavior |
| --- | --- |
| Exchange event / last trade | S1 `ExchangeTimestampNormalizer.normalizeTimestamp` prefers wire exchange time; uses LAST_TRADED_FALLBACK when eligible; clamps future skew to receipt; can emit MISSING. `NormalizedTick` carries the distinct raw last-traded instant. S2 only treats EXCHANGE_WIRE as authoritative and discards the last-trade field and fallback label. S2 does not have an independent LTP freshness clock. |
| Receipt / processing | S1 receipt is systemIngressTimestamp, S2 receipt is attached at parsing, metadata.timestamp is envelope creation. `InstrumentQuoteState.effectiveMarketTimestamp` and aligners may compare ingress for non-wire domains. Aligners reject stale and future values relative to their valuation time, with configurable skew, and reconcile compatible time domains. This is a latest-state policy. |
| Depth and OI | Part of quote/update state rather than independently timed exchange depth/OI feeds. Freshness follows the accepted observation clock. UnderlyingOptionAligner/OptionChainAligner/SpotFuturesAligner and MarketSnapshotBuilder use spot, option sides and exact-expiry futures where required. Check CE and PE freshness independently, futures against both spot and option, and quote freshness independently of LTP. |
| Session and expiry | MarketDataCalendarClient reads S1 NSE_FNO dates, schedule and expiry resolution. V42 and S1 calendar service handle effective special/early-close windows where populated. Active expiry dates come from contract master. Historical completeness of holiday rows and reproducibility of calendar revisions are unverified. |
| Availability | Record receipt, revision publishedAt, and reference publication/availability are different clocks. Revision reads return today's view of a pinned published revision, including corrections that could have arrived after an old decision. |

Source ordering guards and S2 freshness prevent some stale live updates. Latest quote stores, active master, mutable volatility timeline and static rate/yield settings do not establish point-in-time replay. For historical valuation require both observation time and verified availability at or before the cutoff, align within session and declared tolerance, pin eligible dataset/reference versions, and select the last eligible event within each identity. Current quotes, later-published rates/weights/surfaces and corrections applied after the cutoff are ineligible. Track clock provenance independently for every leg and reject or explicitly label any approved fallback. Distinguish final-data research from as-known replay. [S2 aligners](../../src/main/java/com/marketanalytics/synchronization/aligner), [S1 timestamp selection](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/normalization/timestamp/ExchangeTimestampNormalizer.java), [historical contract](04_HISTORICAL_DATA_INTEGRATION.md).
