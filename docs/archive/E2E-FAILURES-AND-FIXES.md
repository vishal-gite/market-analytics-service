# E2E Failures and Fixes — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

| Finding | Evidence | Disposition |
|---|---|---|
| S3 could not decode Snappy Kafka batches | The installed `aiokafka.codec` reported `has_snappy=False`; a no-group consumer failed to read an actual S1 normalized tick with `UnsupportedCodecError`. S3 readiness was previously 503 and its offsets had stalled. | **Fixed and deployed.** Added pinned `cramjam==2.12.1`, a codec round-trip test, and poll-failure logging. Rebuilt S3 only; deployed image `sha256:b84ef6ba8df386b52079d7a5dbe019ef88363f618950941a53ac0d5cc9457d14`. Post-fix actual tick decode succeeded and S3 readiness became 200. |
| S3 S2-output backlog prevents fresh feature serving | Consumer group still had tens of thousands of pricing/Greeks records of lag while S2 continued to publish current records. S3 CPU was 98.50% of its 1-CPU limit. | **Unresolved.** Do not reset offsets or weaken freshness. Throughput/capacity and scheduling need investigation. |
| S3 options snapshot is stale | Latest queried S3 options observation was 05:35:04Z, persisted 09:23:50Z. | API correctly returned `409 STALE_FEATURE_SNAPSHOT`; no stale result was misrepresented as live. **Live acceptance remains blocked.** |
| S2 trigger freshness/synchronization rejections | Runtime logs reported timestamp-domain mismatch, option depth age above 3 seconds, spot/option skew above 1 second, and spot age above 5 seconds. | **Unresolved.** Preserve configured thresholds; analyze timestamp domains and upstream freshness at source. |
| S1 volume/candle warnings | S1 reported negative cumulative-volume deltas and incomplete 5-minute aggregates. Sampled tick also lacked exchange timestamp and volume fields. | **Unresolved.** Verify packet provenance, quality policy, and whether incomplete candles are published/finalized before changing behavior. |

No volumes, databases, Kafka topics, consumer groups, or offsets were deleted or reset. No trading operation was issued.
