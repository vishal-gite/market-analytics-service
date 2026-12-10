# Observability and distributed tracing: incomplete source candidate

> **Status update:** This file records an earlier implementation snapshot.
> Later source-only updates add S1 W3C Kafka headers, S2 W3C propagation through
> Kafka and durable trigger/outbox work, and S3 Kafka retry context continuity.
> Current test results and remaining gaps are documented in
> `LOG-FILE-STORAGE-AND-RETENTION.md`. The S2
> `V6__durable_w3c_trace_context.sql` migration is not applied. No cross-service
> runtime trace is claimed.

This is not an end-to-end tracing implementation. The changes described here
are source-only and have not been deployed. The only implemented propagation
boundary is S3 inbound HTTP and Kafka; S1 and S2 do not yet propagate W3C
trace context. No S1-to-S2-to-S3 trace has been demonstrated.

## Inspection findings

- S1 has an unused thread-local trace helper and an envelope `traceId`, but
  normal tick normalization calls the publishing service with a null trace ID.
  The existing helper uses UUIDs and has no parent span. The Kafka tick
  producer currently sends no `traceparent` header.
- S2 reads S1 envelope trace IDs but does not propagate Kafka tracing headers
  through the normalized-tick consumer. Its durable trigger queue retains
  source event IDs but not trace context; its transactional outbox stores the
  event payload but not Kafka trace headers. The scheduled outbox publisher
  cannot reconstruct the original trace after a retry or restart. Durable
  trace metadata and migrations will be needed to close these gaps without
  changing business payloads.
- S3 already uses structlog JSON rendering for its own application logs.
  Standard-library and server logs are not necessarily JSON. Its Kafka
  consumer retries before offset commit, and the live adapter persists before
  updating the serving cache. Only S2 pricing and Greeks are materialized by
  the live feature adapter; S1 tick/candle feature calculators are not live
  wired.

## Implemented S3 candidate

`app\core\tracing.py` accepts W3C version-00 `traceparent` with lowercase
nonzero 32-digit trace IDs and 16-digit span IDs. A valid incoming trace is
preserved with a fresh child span; missing or invalid context creates a fresh
root. The incoming trace flags are preserved. Unsupported versions are
treated as invalid; `tracestate` is not propagated.

S3 Kafka processing reads the last `traceparent` header and binds trace
context for decoding, the handler and in-process retries. Context is restored
after each record, including exceptions. This does not persist context across
consumer process restarts. The handler and offset commit semantics are
unchanged. HTTP requests accept `traceparent`, create a child or root span and
return the resulting `traceparent`; `X-Request-ID` remains a separate ID.
Outgoing HTTP requests are not yet instrumented.

S3 structlog records include `timestamp` in UTC, uppercase `level`, `service`,
`environment`, `message` and the existing `event`; trace fields appear when
bound. The service and environment are taken from `application_name` and
`application_environment`. `LOG_LEVEL` controls logging. The new
`ANALYTICS_EVENT_RECEIVED`, `ANALYTICS_FEATURE_SNAPSHOTS_PERSISTED`, and
`FEATURE_API_RESPONSE` events are DEBUG, avoiding INFO per tick. Kafka retry
and exhausted-processing logs use WARN and ERROR respectively and include
the exception type, not its message. A successful persistence event is logged
only when the database store returned success and at least one feature snapshot
was produced.

This is not a comprehensive sanitization solution: existing application and
third-party logs, standard-library logs, and formatted exceptions have not
been audited or made uniformly safe. Do not treat the candidate as satisfying
the credential-redaction requirement. New tracing events do not log headers,
payloads, credentials or exception messages.

## Captured synthetic example

This single S3 log was produced by a local Python invocation with a synthetic
incoming header. It is **not** a live-market record or a three-service trace.

```json
{"eventType":"ANALYTICS_EVENT_RECEIVED","direction":"INBOUND","source":"KAFKA","destination":"FEATURE_ENGINEERING","event":"synthetic_analytics_event_received","parentSpanId":"0123456789abcdef","traceId":"0123456789abcdef0123456789abcdef","spanId":"e0b3b8340d06e616","level":"DEBUG","timestamp":"2026-11-12T16:19:40.497478Z","service":"feature-engineering","environment":"test","message":"synthetic_analytics_event_received"}
```

## Isolated verification and remaining work

The S3 offline suite ran with the working directory outside the S3 workspace,
Kafka disabled, no disposable-database port supplied, and the workspace
available only through `PYTHONPATH`: **87 passed, 1 skipped**. The skipped test
requires an explicitly configured disposable PostgreSQL instance. Focused
`test_tracing.py`: **12 passed**. These tests cover W3C parsing, child spans,
missing/invalid context, Kafka-header extraction, HTTP propagation, JSON
fields, retry context continuity, cleanup and absence of an exception message
in the new retry log. They do not prove general credential redaction or
cross-process persistence.

Still required: implement S1 and S2 JSON logging and W3C propagation; preserve
context durably through S2 trigger coalescing, recovery, outbox and retries;
instrument outbound HTTP and remaining stages; audit and sanitize all log
paths including exceptions and framework logs; define sampling; add focused
cross-service and restart tests; and capture an actual isolated S1-to-S2-to-S3
synthetic trace. No S1 or S2 tracing tests were run in this work. No live trace
is claimed.
