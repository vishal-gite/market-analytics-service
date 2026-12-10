# S2 Live Acceptance Report — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Result: PARTIAL.** S2 was running and producing current PostgreSQL pricing/Greeks output from the live session, but trigger rejections and end-to-end event correlation were not resolved.

## Evidence

- S2 Docker container was running and healthy while S1, S3, Kafka, PostgreSQL/TimescaleDB, and Redis were also running.
- At 09:28:06Z the latest pricing row had current `time`, `source_event_timestamp`, and `source_received_timestamp`, and `quality_status=VALID`. The queried ten-minute sample contained 4,627 rows classified `VALID`.
- Actual S2 analytics topics were consumed by S3, but consumer group lag remained very high: at the final sample pricing/Greeks lag was 38,573/38,851 on partition 1 and 18,241/19,051 on partition 0. This blocked current S2-to-S3 feature freshness.
- Previously observed trigger rejections included incompatible timestamp domains, option depth older than the configured 3-second limit, spot/option skew above 1 second, and spot age over 5 seconds. Thresholds were not weakened.

## Not accepted / not tested

Every pricing model's live output was not independently benchmarked in this run. Full IV solver convergence/edge cases, Greeks finite-difference checks, volatility and liquidity formulas, option-chain completeness, futures rollover, PostgreSQL/Redis consistency, transaction rollback, outbox recovery, and a correlated S2 Kafka publication trace were not established. Current valid rows and a healthy container do not prove these paths.

No S2 source change or deployment was made during this continuation.
