# Live Market End-to-End Acceptance Report — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

## Verdict

**PARTIAL — production acceptance not achieved.** S1, S2, and S3 ran simultaneously in Docker with Kafka, PostgreSQL/TimescaleDB, and Redis healthy. Actual Kite-derived S1 ticks were present in Kafka; S2 produced current valid pricing/Greeks data; repaired S3 consumed S1 tick/candle traffic and became ready. However, S3's S2 analytics partitions remained tens of thousands of records behind, the newest persisted S3 options snapshot was hours old, and the authenticated feature API correctly returned `409 STALE_FEATURE_SNAPSHOT`. No single current event was traced by event ID/trace ID through every service and into a fresh feature response.

## Runtime evidence

| Stage | Result | Evidence |
|---|---|---|
| Kite → S1 | PASS, bounded | Manual Kite authentication was already `ACTIVE`. At 09:26:05Z S1 reported `CONNECTED`, 6,477 frames, 26,963,802 bytes, 0 reconnects, and a recent heartbeat. |
| S1 → Kafka | PASS, bounded | An actual `TICK_NORMALIZED` BANKNIFTY index event (token `260105`) was read from `marketdata.ticks.normalized`; example at 09:23:17Z had price `61016.45`. A sampled earlier event had missing exchange time, null quantity/volume, and `timestampSource=MISSING`; field completeness is not established. |
| Kafka → S2 | PASS, bounded | S2 PostgreSQL's latest pricing row at 09:28:06Z had matching source/market timestamps and `quality_status=VALID`. Earlier S2 diagnostics also showed timestamp-domain, quote-age, depth-age, and spot/option-skew rejections. |
| S2 → S3 | PARTIAL / BLOCKED on freshness | S3 consumed and durably persisted S2 pricing/Greeks records, but the latest persisted S3 options input observed at 05:35:04Z was persisted at 09:23:50Z. At the final offset sample, pricing/Greeks partition-1 lag was 38,573/38,851 records; partition-0 lag was 18,241/19,051. S2 continued publishing while S3 processing remained CPU-bound. |
| S3 S1 inputs | PASS, bounded | In the five-minute database window, 4,857 normalized-tick events and 176 Greeks / 541 pricing events were persisted; latest tick observation was 09:22:53Z but persisted at 09:28:12Z. One-minute candle inputs were persisted through 09:23:08Z with observations at 09:22Z. This proves ingestion, not freshness. |
| Feature API | BLOCKED for live options | An authenticated query against the latest S3 `options_pricing` snapshot returned HTTP 409 `STALE_FEATURE_SNAPSHOT` (observation 05:35:04Z, persisted 09:23:50Z). No options response was presented as current. No `price`/`liquidity` snapshot was within the configured 30-second serving limit during the check. |

S3 `/ready` returned HTTP 200 after the fix, reporting PostgreSQL, TimescaleDB, Redis, Kafka, and the durable Kafka consumer available. S3's Docker healthcheck was healthy. The current feature API stale rejection is correct safety behavior, but it does not meet the live-feature acceptance requirement.

## Defect fixed and deployment

The S3 image lacked `cramjam`, which `aiokafka` 0.12.0 requires to decode Snappy-compressed Kafka batches. A no-group, read-only consumer could not decode a real S1 tick and raised `UnsupportedCodecError`. `cramjam==2.12.1` was added to S3 dependencies, poll failures now emit an error before being re-raised, and a Snappy codec round-trip regression test was added. The new S3 image (`sha256:b84ef6ba8df386b52079d7a5dbe019ef88363f618950941a53ac0d5cc9457d14`) passed an in-image Snappy round-trip and was deployed by recreating only S3. After deployment, S3 reached readiness and consumed actual compressed S1 ticks and candles. Kafka offsets, volumes, topics, databases, and dependency containers were not reset or removed.

## Test scope and remaining acceptance gaps

- S3 Kafka/tracing tests: **17 passed**. A separate actual Kafka tick read/decode in the deployed S3 image passed.
- All three applications and required dependencies were running simultaneously in Docker at final inspection.
- No order, GTT, or trading operation was issued. Kite authentication remained manual and was already active; no login or desktop notification was needed.
- Not established: complete instrument/expiry coverage, all quality edge cases, subscription acknowledgement/reconnect, candle boundary/recovery correctness, full S2 pricing/IV/Greeks independent benchmarks on live data, S2 outbox/Kafka event correlation, S3 complete feature freshness, a single end-to-end trace, fault-injection recovery, or a stable ten-minute fresh-feature SLO.
- S3 CPU was 98.50% of its 1-CPU limit, host available RAM was 0.9 GB of 15.7 GB, and the S2 output lag was not draining. Treat this as a throughput/readiness blocker.

Detailed service results: [S1](S1-LIVE-ACCEPTANCE-REPORT.md), [S2](S2-LIVE-ACCEPTANCE-REPORT.md), [S3](S3-LIVE-ACCEPTANCE-REPORT.md), [failures and fixes](E2E-FAILURES-AND-FIXES.md), [production gaps](PRODUCTION-READINESS-GAPS.md), and [Docker health](DOCKER-DEPLOYMENT-AND-HEALTH-REPORT.md).
