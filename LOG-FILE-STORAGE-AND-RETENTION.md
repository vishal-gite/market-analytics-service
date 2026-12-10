# Numeric trace IDs and persistent JSON logs

## Status

This is a source-only implementation. No service container was started,
recreated, restarted, or deployed for this change. The three host directories
exist, but they contain no captured application logs yet. The code and
configuration checks below do not prove that the deployed runtime is writing
to them.

## Locations and format

The shared Windows host location is
`<USER_HOME>\workspace\market-platform-logs`:

| Service | Host directory | Container directory |
|---|---|---|
| S1 | `...\market-platform-logs\s1` | `/var/log/market-data` |
| QFAE | `...\market-platform-logs\qfae` | `/var/log/qfae` |
| S3 | `...\market-platform-logs\s3` | `/var/log/feature-engineering` |

Each Compose file bind-mounts its service directory. Removing or recreating a
container does not remove files in the host directory. The Compose files passed
configuration-only validation; no containers were started.

S1 and S2 use Logback JSON Lines encoders for stdout and a rolling file
appender. S3 uses one JSON formatter for stdout and its rotating file handler.
The JSON object starts with `traceId`, followed by UTC `timestamp`, `level`,
`service`, and `environment`; available MDC/context fields follow. The trace ID
is a JSON string and exactly ten decimal digits. `spanId`, `parentSpanId`,
`eventId`, and instrument identity remain separate fields when available.

The Java files use service labels in their file names with date and numeric
rollover suffixes, for example `S1-YYYY-MM-DD.0.jsonl.gz`. S3 uses
`S3-YYYY-MM-DD.jsonl` and compressed numbered archives. These are JSON Lines
files; each record is one JSON object per line.

## Trace ID generation and propagation

All three services reserve disjoint numeric ranges from the shared Redis
counter `market-platform:trace-id-counter:v1` using atomic `INCRBY` blocks of
1,024 IDs. A reservation is amortized across local allocations. S1 assigns a
trace at normalized-tick entry and attaches `trace-id`, W3C `traceparent`, and
valid `tracestate` Kafka headers. S2 validates the header and envelope IDs,
starts a child context when the incoming parent matches, and carries valid
`tracestate` through asynchronous work. S2 durable trigger and outbox records
now retain both `traceparent` and `tracestate`; retry publication creates a
child span while retaining the decimal trace ID. This S2 persistence requires
the new `V6__durable_w3c_trace_context.sql` migration, which has not been
applied to any database. S3 extracts decimal and W3C Kafka context and also
supports incoming HTTP `traceparent`; its in-process retries retain trace
identity. No complete S1-to-QFAE-to-S3 trace has yet been demonstrated.

Incoming decimal trace IDs are accepted only when they match `[0-9]{10}`.
Invalid/missing values are replaced at the relevant ingestion boundary.
W3C trace IDs are the zero-padded hexadecimal representation of the decimal
ID; span IDs remain independent 16-hex-character values.

IDs are unique across services only while all allocators use the same intact
Redis counter. Redis data loss, restoration to an earlier counter, or manual
key reset can permit reuse. The namespace is finite (`0000000001` through
`9999999999`); allocators fail rather than wrap on exhaustion. Reservation
blocks can leave gaps after process restart. Logs outside a bound processing
flow use `0000000000` as a format-valid placeholder; this sentinel is not a
unique flow ID and cannot be used to correlate unrelated startup/framework
logs.

## Rotation, retention, and logging behavior

- S1/S2 rotate at approximately 100 MB. The custom appender performs
  size/time rollover, compresses closed segments on the asynchronous file
  worker, and prunes to at most ten compressed archives per service at startup
  and after rollover. The controlled 1 KB rollover test parsed the compressed
  JSONL and confirmed all six records remained; a separate test prunes more
  than ten archives while preserving the active file and other service logs.
- S3 rotates at the configured 100 MB default, compresses archives, and prunes
  to the configured ten most recent rotated files per service. The active
  dated file is separate from the archive count.
- Java file output is asynchronous with an 8,192-event queue and does not block
  market processing when that queue is full; extreme file-sink backlogs can
  drop queued file events while stdout continues. S3 writes through standard
  logging handlers; logging errors are sent through the logging error path and
  do not intentionally terminate the app.
- `QFAE_LOG_LEVEL` controls all three services, defaulting to `INFO`. Lower
  verbosity to `WARN` in noisy environments; use `DEBUG` only for diagnosis.
- Compose configuration was validated without starting containers. S2
  validation required a temporary, command-local placeholder for the required
  `REDIS_PASSWORD`; it was not written to a file or used to start a service.

## Searching

PowerShell search across all service directories:

```powershell
Get-ChildItem '<USER_HOME>\workspace\market-platform-logs' -Recurse -File |
  Select-String -SimpleMatch '"traceId":"1234567890"'
```

Compressed `.gz` archives need to be decompressed or searched with a gzip-aware
tool. `docker compose logs` reads stdout; host files are independent of Docker
container lifecycle.

## Security and troubleshooting

The encoders put the trace ID first and redact/filter sensitive values and MDC
keys for common credential names. W3C `tracestate` and `baggage` values are
excluded from S2 structured log fields. They do not prove that every existing
third-party or application log message is free of secrets; do not log
credentials, authorization headers, or full market payloads. Java exception
records include exception type, not a stack trace. S3 recursively redacts
sensitive structured keys and common credential patterns in strings.

If files are absent, check that the host directories exist and are writable by
Docker Desktop, confirm the Compose bind source, and inspect startup logs for a
file-handler initialization warning. Do not edit shared Redis or restart a
running service as a diagnostic step without approval. The host folders were
created, but permission behavior and persistence across container recreation
were not tested because no container lifecycle operation was performed.

## Verification evidence and limitations

- Earlier S1 focused encoder/rotation/retention/normalization/publishing/Kafka
  tests passed: **8 tests, 0 failures**. Phase A W3C trace/publishing and
  encoder-redaction tests passed **12 tests, 0 failures, 0 errors, 0 skipped**.
- S2's complete Maven suite after its Phase A update passed **110 tests, 0
  failures, 0 errors, 3 skipped**. After adding trace-state/baggage log
  exclusion, the directly affected S2 tests passed **7 tests**. The isolated
  PostgreSQL repository test was skipped; V6 has not been applied to a database.
- Earlier S3 tracing/Kafka tests passed **16 tests** and the full offline suite
  passed **89 tests, 1 skipped**. Current Phase A tracing/Kafka and log-redaction
  tests passed **23 tests**; durable-store tests passed **4 tests**.
- All three Compose files passed `docker compose config --quiet` (S2 with the
  command-local validation placeholder noted above). The requested host paths
  and service subdirectories exist.
- S3 tests check JSON parsing, the leading trace field, stdout/file record
  equality, redaction, retry context preservation, disjoint Redis allocation
  blocks, compression, and retention. There is no captured file from a running
  container.
- S1/S2 source and focused tests cover W3C Kafka propagation; S2 durable
  outbox/trigger records retain the W3C context. No single isolated
  S1-to-QFAE-to-S3 test has demonstrated one trace ID through all three
  implementations. No cross-service JSON log sequence, Docker stdout/file
  equality check, host-file survival test, or runtime trace is claimed.

Minimum remaining acceptance work is to run the disposable migration test and
add an isolated cross-service test that asserts the same decimal trace ID
appears in S1, S2, and S3 records. V6 must be reviewed and applied before
deploying this S2 source. Verify host-file writes and persistence across
container recreation only after separate approval to restart or deploy
services.

## Phase A end-to-end verification status

The current tests prove each implementation boundary independently using the
synthetic decimal trace ID `1234567890`: S1 attaches it to the normalized-event
Kafka record; S2 creates a child context and publishes Kafka headers; S3
preserves the inbound context through its handler retry and exposes
`traceId`/`spanId`/`parentSpanId` in captured retry logs. The synthetic parent
span `0123456789abcdef` is checked in the S2 and S3 tests. These are separate
tests, not a single S1-to-Kafka-to-QFAE-to-Kafka-to-S3 execution, so they do not
prove end-to-end continuity or recovered S2 durable retry behavior.

S2's full Maven suite includes a Spring context test whose defaults point to
localhost services; its output showed a rejected request to the local S1 URL
and Kafka listener/group startup activity. The suite should therefore not be
treated as proof of strict infrastructure isolation. No database migration or
intentional operational-data write was performed, but this run cannot establish
that it had no interaction with local Kafka. A future complete verification
must use a dedicated isolated PostgreSQL and Kafka namespace, apply V6 only
there, then assert producer/consumer headers, durable trigger and outbox
recovery/retry, and captured logs before and after each boundary. No Phase B
work should start until that acceptance run is complete or the remaining
durable-boundary gap is explicitly accepted.
