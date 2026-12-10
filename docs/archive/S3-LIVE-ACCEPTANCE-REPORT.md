# S3 Live Acceptance Report — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Result: PARTIAL / NOT PRODUCTION-READY FOR LIVE OPTIONS.** The missing Kafka codec was fixed and deployed; S3 became ready and processed actual S1 tick/candle traffic. It had not caught up to current S2 analytics, and the feature API correctly rejected a stale options snapshot.

## Fix and runtime evidence

- Root cause: the S3 image had `aiokafka==0.12.0` without its optional `cramjam` Snappy codec. A read-only fetch of a real compressed S1 tick raised `UnsupportedCodecError`.
- Added `cramjam==2.12.1`, poll-error logging, and a Snappy round-trip regression test. Focused Kafka/tracing suite: **17 passed**.
- Rebuilt and verified image: `sha256:b84ef6ba8df386b52079d7a5dbe019ef88363f618950941a53ac0d5cc9457d14`. Recreated only the S3 container. No Kafka offset reset or persistent-data change.
- After rollout, S3 `/ready` returned 200; PostgreSQL, TimescaleDB, Redis, Kafka, and the durable consumer were reported available. The deployed image successfully decompressed and decoded a real BANKNIFTY tick. S3 PostgreSQL recorded actual `marketdata.ticks.normalized` and `marketdata.candles.1m` events.
- S3 also persisted actual S2 analytics records, but the latest options input was observed at 05:35:04Z and persisted at 09:23:50Z. The authenticated `options_pricing` API query returned HTTP 409 `STALE_FEATURE_SNAPSHOT`. No current options feature value was served.
- Latest measured consumer lag was tens of thousands of S2 pricing/Greeks records. S3 CPU was 98.50% at its 1-CPU limit. A fresh price/liquidity snapshot within the API's 30-second maximum age was not available.

## Not accepted / not tested

Current options freshness, complete S2-to-S3 trace continuity, all feature formulas, out-of-order/replay and partial-failure recovery, concurrency isolation, long-run memory/CPU behavior, and a stable live-feature API SLO remain unverified. `/health` and `/ready` do not substitute for a fresh feature response.
