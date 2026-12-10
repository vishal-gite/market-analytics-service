# S1 Live Acceptance Report — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

**Result: PARTIAL.** Kite connectivity and actual normalized Kafka traffic were observed; complete field-level quality and option-contract acceptance were not established.

## Evidence

- Kite status was already `ACTIVE` through the previously verified expiry. At 09:26:05Z, read-only connectivity status reported `WS_CONN_0=CONNECTED`, 6,477 frames, 26,963,802 bytes, 0 reconnects, and a recent heartbeat.
- The last verified subscription summary contained 87 instruments (3 NSE, 84 NFO). That exact list and post-deployment broker subscription acknowledgements were not re-collected in this observation.
- A real `marketdata.ticks.normalized` record for BANKNIFTY index token `260105` was read. The 09:23:17Z sample had LTP `61016.45`; a prior event had LTP `60995.70`. S3 later successfully decompressed and decoded a real Snappy Kafka batch.
- Sampled normalized index data had null exchange timestamp, last-traded quantity and total volume, with `timestampSource=MISSING`. This is not sufficient to validate all fields or conclude the missing fields are acceptable for each downstream calculation.
- Earlier S1 diagnostics showed `NEGATIVE_VOLUME_DELTA` quarantines and incomplete 5-minute aggregates containing 4 of 5 one-minute bars. Finality/publication behavior and root causes were not verified.

## Not accepted / not tested

Instrument master refresh/version consistency, expiry rollover and expired-contract filtering, active CE/PE/futures selection, Kite subscription acknowledgements, reconnect/resubscribe, invalid-token behavior, packet-level ordering/deduplication, all quality thresholds, final candle OHLCV and restart recovery, Kafka headers/partition-key/event-ID guarantees, and complete NIFTY/BANKNIFTY option-chain comparison remain unverified. No trading endpoints were used.

S1 was running in Docker. A service-level readiness/health verdict was not inferred from container state alone.
