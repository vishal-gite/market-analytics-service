# Production Readiness Gaps — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

## Blocking

1. **S3 analytics freshness/throughput:** S3's options snapshots lagged the current S2 tail by hours, with tens of thousands of queued records and CPU at 98.50% of its 1-CPU limit. The feature API returned `STALE_FEATURE_SNAPSHOT`; live options serving is not accepted.
2. **No correlated end-to-end proof:** No single instrument event ID/trace ID was verified across the Kite packet, S1 Kafka record, S2 consumption/calculation/outbox, S3 durable feature snapshot, and a fresh API response.
3. **S2 trigger rejections:** Timestamp-domain, spot-age, depth-age, and spot/option-skew rejections remain unexplained. Do not relax safety thresholds without proving the source timestamps and synchronization semantics.

## High priority

- S1 `NEGATIVE_VOLUME_DELTA` and incomplete 5-minute candle warnings remain unresolved; validate how late/partial candles are persisted and published.
- S1 sample tick events lack exchange time and volume/quantity fields. Define which analytics/features may safely use ingress timestamps and mark unavailable fields explicitly.
- Host available memory was 0.9 GB of 15.7 GB at final inspection; S1/S2/S3 and shared services had significant CPU use. Complete the sustained resource/load test before production.
- Validate active-expiry contracts, CE/PE pairing, futures mapping, and actual Kite subscription acknowledgement for the target instruments.

## Not completed

Independent live mathematical benchmarks for pricing, IV, Greeks, volatility, and liquidity; outbox/database/cache failure recovery; Kafka interruption/rebalance/replay tests; S3 API pagination/filter/unknown-instrument tests; and ten-minute live stability/SLO acceptance remain incomplete.

## Safety status

Manual Kite authentication was already active. No credentials were exposed, no order/GTT/trading operation was called, no Kafka offset reset was made, and no persistent volume/data was removed.
