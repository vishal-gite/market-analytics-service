# 04 Historical data integration

```mermaid
flowchart LR
  A["Provider backfill by chunk"] --> B["Persist rows and coverage; enqueue archive work"]
  B --> C["Archive publication acknowledged"]
  C --> D["Flink commits Iceberg"]
  D --> E["Commit evidence and manifest readiness"]
  D --> F["Derivation and dataset processing jobs"]
  F --> G["Published immutable research revision"]
  G --> H["Bounded query or async export with resolved pin"]
  E -. notification .-> I["Consumer discovery and reconciliation"]
  G -. notification .-> I
```

## Lifecycle and candle API

`HistoricalController` exposes backfill job lifecycle and token-scoped coverage and candle reads. Chunk/job completion reflects ingestion state. `DatasetManifestEventFactory.eventsFor` withholds DATASET_READY unless successful ingestion has evaluated coverage without unresolved gaps, tracked archive sends are confirmed, canonical ID is present and Iceberg status is COMMITTED. Archive ack and archive commit are independent. Commit evidence is job-scoped and does not replace row/count/coverage inspection. A published research revision has its own dataset, constituents, completeness and snapshot lineage. Publication can describe partial coverage. Treat notifications as discovery hints and reconcile with REST.

All routes below are under `/api/v1/historical`. `WebSecurityConfig` requires authentication for these routes. `ServiceApiTokenFilter` accepts a configured static bearer token through a constant-time comparison. Deployment token wiring and endpoint permissions require runtime verification.

| Method and path | Parameters | Response and constraints |
| --- | --- | --- |
| GET /jobs/{jobId}, /jobs/{jobId}/manifest, /jobs/{jobId}/reconciliation, /jobs/{jobId}/failures | UUID | Job state, DatasetManifest, audit record or chunk failures. |
| GET /coverage/{instrumentToken}, /candles/{instrumentToken} | i64 token, from/to Instant, timeFrame enum default ONE_MINUTE | Operational coverage or list of CandleBar. Token-scoped and unpinned. |
| GET /research-datasets | page=0, size=50 | PageResponseDto of ResearchDatasetResponseDto. |
| GET /research-datasets/{datasetId} | UUID | id, datasetKey, instrumentScope, timeframeSet, providerScope, createdAt, latestRevisionNumber. |
| GET /research-datasets/{datasetId}/revisions | page, size | Page of ResearchDatasetRevisionResponseDto. |
| GET /research-datasets/{datasetId}/revisions/{revisionId} | UUIDs | id, researchDatasetId, revisionNumber, datasetSchemaVersion, coveredFrom/To, completenessStatus, outputContentHash, status, producedByJobId, createdAt, publishedAt. |
| GET .../{revisionId}/constituents | page, size | Page of constituent id, instrumentToken, canonicalInstrumentId, timeframe, tradingDate, availabilityStatus, sourceJobId, recordCount. |
| GET .../{revisionId}/coverage and /quality | UUIDs | Same coverage DTO currently, with revisionId, completenessStatus, totalConstituents and countsByAvailabilityStatus. No row-level quality flags here. |
| GET .../{revisionId}/lineage | UUIDs | DatasetLineageResponse with revision identity/status/hash, producer job and counts. Each constituent has instrumentToken, canonicalInstrumentId, timeframe, tradingDate, availabilityStatus, sourceJobId, supersededByJobId, sourceJobType/status/idempotency key/Flink job ID/snapshot ID, triggeredByCorrection and correctionClaimedGeneration. |
| GET .../{revisionId}/data | instrumentId UUID, timeframe String, from/to Instant, page=0, size=50 | HistoricalCandleQueryResponseDto `{page,resolvedSnapshotId,truncated}`. Bounded read then in-memory page slice. |
| POST .../{revisionId}/exports | JSON canonicalInstrumentId UUID, timeframe String, from/to Instant, optional idempotencyKey | 202 ExportJobStatusResponseDto. Default idempotency key hashes revision/instrument/timeframe/range; reusing request returns existing job. |
| GET .../{revisionId}/exports/{exportJobId} | UUIDs | Export scope/state, resolvedSnapshotId, rowCount, sizeBytes, truncated, downloadUrl, downloadUrlExpiresAt, failureReason, createdAt, startedAt, completedAt. |

Page DTO has items, page, size, totalElements and totalPages. Size 1–200 and nonnegative page. Reader cap defaults 10,000 rows and 400 days (service uses duration days); controller loads bounded row set before paging, so paginating cannot recover rows past truncation. Use nonoverlapping request slices, check row bounds and retain exact scope with each pin. Export cap defaults 1,000,000 rows and presign expiry 60 minutes. Poll status until terminal, treat empty/truncated separately, check expiry and retry same submission idempotently where appropriate. Do not assume retries renew expired URLs or rerun terminal jobs. Invalid range/paging and nonpublished revisions return 400, missing or mismatched resource UUIDs return 404, disabled features can return 503 and a rejected service token returns 401. Backend/reader/pin failures are distinct from empty scopes. The consumer should preserve response diagnostics and retry transient backend errors only. Use compatible timeframe codes from revision constituent metadata rather than assuming the token endpoint enum syntax applies here.

`RevisionSnapshotResolver.resolve` validates published revision and dataset ownership, matches constituent scope by instrument/timeframe/date, resolves producing jobs’ recorded snapshots and asks Iceberg inspector to validate selection by snapshot sequence. Missing or ambiguous pins fail, while a genuine no-constituent scope returns an empty result. The chosen snapshot can depend on exact scope. Preserve resolvedSnapshotId per slice, verify range/pin agreement and distinguish no-data from truncation. Parquet writer and row API share the candle read mechanism. Inspect supported snapshot lifetime and populated output before acceptance.

Selected field dictionary for manifest and archival lineage:

- `DatasetManifest`: datasetId String (token/timeframe/range identity), datasetVersion and schemaVersion i32, jobId UUID, instrumentToken i64, tradingSymbol String, isDerivative boolean, exchangeSegment enum, provider String, canonicalInstrumentId UUID?, timeframe enum, fromTimestamp/toTimestamp time, chunksSucceeded/Failed/Pending i32, recordCount i64, completenessStatus and missingDataEvaluationStatus enum, missingDataSummary list, jobCreatedAt/generatedAt time, archivePublicationCounts object? (attempted/confirmed/unconfirmed i64), icebergArchiveCommitStatus enum. Shape version 4. An empty missingDataSummary is interpretable only with evaluated status.
- Candle archive schema additionally stores record_id/canonical_instrument_id/provider/exchange/segment/trading_symbol/candle_interval/source_job_id/source_chunk_id strings, provider_instrument_token i64, ingested_at timestamp, schema_version i32, archive_sequence i32?, plus bar times and values. API rows omit those row-level identities and ingest times except provider/timeframe. Parquet is also a projected schema, not a raw event log.

S2 already calls the legacy token candle API with type mapping and filters invalid bars through volatility paths. `MarketDataHistoricalCandleClient.HistoricalCandleDto` converts to OhlcBarObservation and does not preserve returned OI on that path. Scope for the smallest new integration is an authenticated revision/coverage/query client plus explicit replay input metadata, stable per-slice checkpoints and idempotent analytics persistence. Start with bounded REST and use async Parquet only where necessary. Consume readiness notifications as optional discovery accelerators. Keep historical replay isolated from the latest live quote store and resolve effective instruments, sessions and approved rates before evaluation. There is no current dataset client, Parquet reader or historical analytical job ledger in the inspected S2 path.

[research controller](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/controller/ResearchDatasetController.java), [manifest gate](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/manifest/DatasetManifestEventFactory.java), [snapshot resolver](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/query/RevisionSnapshotResolver.java), [export controller](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/controller/ExportController.java), [S2 historical client](../../src/main/java/com/marketanalytics/instrument/client/MarketDataHistoricalCandleClient.java).

## Dhan ATM-relative data

`RollingOptionIngestionController` starts jobs, reports status and supports resume/cancel. Dhan client parses requested arrays into nullable `RollingOptionObservation` values. Chunk execution persists observations with revision-aware upsert and archives through `RollingOptionOutboxDispatcher` and `RollingOptionArchiveJob` to `historical.rolling_option_observations`. RollingOptionIdentity computes a stable UUID from provider, underlying security ID, segment/type, expiryFlag/code, ATM-relative strike label, side and interval. Row identity derives from series/time, while outbox logical event identity is derived from sourceChunkId, schemaVersion and MAX(revision) for the chunk. This is not a complete version vector. See IC-08 in the [gap register](07_SERVICE_2_INTEGRATION_GAP_REGISTER.md) for a changed-row suppression case. A logical retry and an updated observation are different events.

`GET /rolling-options/data` requires `provider, underlyingSecurityId, exchangeSegment, instrumentType, expiryFlag, expiryCode, strike, optionType, intervalMinutes, from, to`, with the same page defaults/caps. The controller passes null snapshot input to its service, so resolvedSnapshotId reports the actual read without pinning the next request. Results are bounded, ordered by observation time and can truncate. DTO fields:

| Fields | Type and meaning |
| --- | --- |
| recordId, rollingSeriesId, datasetCategory, sourceProvider, underlyingSecurityId, exchangeSegment, instrumentType, expiryFlag, strikeLabel, optionType | String; rolling identity and descriptors. Provider defaults DHAN on ingestion, expiryFlag/code represents selection bucket, not resolved expiry. |
| expiryCode, intervalMinutes, schemaVersion | i32; bucket selector, minutes and archive schema. Treat older interval metadata with compatibility care. |
| observationTime, ingestedAt | Instant; bar timestamp and ingestion time. Neither ensures original market availability of the row's latest content. |
| open/high/low/close, actualStrike, underlyingSpot | Nullable decimals, DB/Iceberg 18,4. Values depend on requested and returned fields. |
| volume, openInterest | Nullable i64 in provider units. |
| impliedVolatility | Nullable decimal, PostgreSQL NUMERIC(10,4) and Iceberg decimal(18,6). Provider value, scale/convention and live response unverified. |
| sourceJobId, sourceChunkId | String lineage. Per-observation revision number, exact expiry and canonical option ID absent from public DTO. |

Use for coverage-aware ATM-relative descriptive returns, same-bucket OHLC/OI/IV statistics with contract-switch caveats, or spot/actual strike distances when present. Exact-contract or expiry-dependent IV/Greeks, attribution, parity pairs and dealer exposure cannot be established by the selector alone. For approved exploratory reproducibility capture the complete response slices as immutable checksummed S2 inputs, including acquisition time, query tuple, snapshot IDs and truncation checks. Reject mixed snapshots for coherent multi-page samples. Such a capture establishes what the consumer read at acquisition time. No candle-equivalent immutable revision, export or live Dhan response verification was established.

[rolling query controller](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/rollingoption/RollingOptionIngestionController.java), [rolling DTO](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/src/main/java/com/marketdata/historical/controller/dto/RollingOptionObservationResponseDto.java), [rolling Iceberg schema](https://github.com/vishal-gite/market-data-service/blob/b71d687e99ec9f610468795cbdced3d20a46358e/flink-datalake/src/main/java/com/marketdata/datalake/iceberg/RollingOptionIcebergSchema.java), [matrix](06_ANALYTICAL_INPUT_DEPENDENCY_MATRIX.md).
