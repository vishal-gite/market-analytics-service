# Existing configuration and verification

## Prompt 9 causal control and live volatility

Use a fresh isolated epoch. Pre-create and pin the added epoch topics cut-admit, cut-certified, cut-lifecycle, volatility-work and v2-realized with the same placement partition count and finite retention. Confine certified writes to the attestor and its own task fan-out.

Enable analytics.shadow.chain-causal-enabled and submit the cut shape to cut-admit. The attestor runs on a separate bounded consumer and acknowledges admission after producer acknowledgement. This boundary is at least once. The task-owned downstream lifecycle is transactional. Incomplete attestation produces a durable disposition and falls back to ordinary partial handling if timely.

Manifest autoCuts entries specify underlying, exchange, segment, exact expiry, effective carry, optional quantity evidence and cadenceSeconds from 2 to 30. Eligible quote updates coalesce as optional owner-local dirty slots. volatilityWindows entries specify instrument, intraday timeFrame, 3 to 32 bars and nominal periodsPerYear. Accepted finalized/corrected candles queue bounded affected same-session windows. Apply V7 and V8 before starting the chain projection. Check cut-lifecycle for rejection, capacity, expiry and incomplete evidence.

## Batch 4 shadow chain operations

Enable `analytics.shadow.chain-cuts-enabled` alongside the existing shadow switch only in an authorized shadow epoch. Pre-create the epoch-scoped `cut-requests`, `cut-work` and `v2-chain` topics with the routing partition count and finite delete retention. Use a fresh epoch for the changed topology. The existing topic budget includes these topics. Pin all data topic IDs in the deployment manifest's `topicIds` map, and retain changelog IDs for audited resume where available.

An authorized control producer sends a `ChainCut` record keyed by `underlying/exchange/segment/expiry`. Include the exact expiry, market and knowledge cuts, deadline, epoch, reference generation and effective carry evidence. Optional quantities require effective provider/specification unit attestation. Optional scenarios are bounded at eight. Only the private dispatcher writes the per-shard commands. Cuts span at most 60 seconds from market cut to deadline. The worker keeps up to 16 pending cuts per task.

Set `analytics.shadow.chain-projection-enabled` and `analytics.shadow.chain-projection-topic` to project a private output topic into migrated V7 tables. Check capture rejection, capacity, expiry, task lag and projection lag. A projection error stops its container and retains the offset for recovery. A connected worker emits partial shadow results while original-source completeness remains unverified.

`analytics.pricing.iv-solver.market-volatility-radius` defaults to 0.05 absolute volatility. The aligned market solver requires attested tick size. Exact numerical invocation controls root accuracy separately.

## Service identity and compatibility

Quantitative Financial Analytics Engine (QFAE) is Service 2. The repository, Maven coordinates and project name, JAR and image names, Java packages, Spring application name and Compose identifiers retain their existing values. Kafka groups, Streams application IDs, transactional and topic IDs, keys, event and schema IDs, stores, changelogs, epochs and state directories keep their identities to preserve positions and recovery. Database objects, Flyway versions, Redis keys, REST paths and health responses, model-version and publisher tags, configuration keys, environment variables, metrics, tracing, discovery and authentication contracts retain their values. The Maven description is display metadata.

Prompt 7 requires a fresh opt-in shadow epoch due to the journal partition-key change. On resumed epochs, startup rejects committed positions outside retained starts/ends, nonempty input partitions without positions, and missing expected changelog topics. Automatic reset remains disabled for resume. Topic recreation with indistinguishable positions and compacted-history completeness require separate durable deployment evidence. See the [review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3).

An empty offset group with prior epoch output now reports `RETAINED_INPUT_GAP` in either bootstrap mode. Check the offset and topic history before authorizing a fresh replay epoch.

For Prompt 5.1, start a new shadow epoch to change the dedup clock. Startup compares committed offsets with retained beginnings. Any existing committed offsets force reset policy `none` even if the bootstrap flag is true. A new group with prior output coordinates is rejected. Initial bootstrap can only observe the retained source range. Keep the original required range externally if it must be audited. Idle or newly added partitions without offsets on resume require an explicit operator-approved recovery plan. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Batch 1 shadow operations

Legacy mode is the default. To add the shadow client in an authorized isolated environment, set the following Spring Boot properties via command-line arguments, external config or environment. Use a distinct state directory for each instance on one host. Run the usual Service 2 application with the existing legacy prerequisites. The shadow bootstrap setting is separate from the legacy broker setting.

| Property suffix after `analytics.shadow.` | Implemented default / constraint |
| --- | --- |
| `enabled` | Off. Set true only after provisioning. |
| `bootstrap-servers`, `manifest` | Required when enabled. Broker address and manifest file, supplied externally. |
| `namespace`, `state-directory` | `s2-shadow`, `./.s2-streams`. Use a private durable directory for a running instance. |
| `bootstrap-from-earliest` | False. Kafka reset policy `none`. Use true only for an authorized new shadow replay after checking the retained starting offsets. Verify any resumed epoch returns to `none` and has an acceptable input position. |
| `threads`, `quote-history` | 1 and 32. Legal ranges are 1–8 and 1–64. |
| `dedup-retention`, `topic-budget-bytes` | 1 hour and 4 GiB. Dedup accepts 1 minute–2 days. Topic cap counts replica bytes and excludes local/changelog storage. |
| `source-topics` | Five audited observation topics in the [wire contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#batch-1-shadow-wire-contract). An isolated tick-only trial can supply just the normalized tick topic. |

1. Capture an approved eligible cohort and actual exchange/segment UTC session intervals from verified records or externally validated market specifications. Include special or early closes explicitly. The manifest is JSON with `epoch`, `partitions`, `strikeBucketWidth`, `placements` and `references`. Each placement has `shard` with `underlyingId`, `expiry` and `bucket`, plus `partition`. References have `generation`, `entries` and `sessions`. An entry has `binding`, `effectiveFrom`, optional `effectiveTo`, `knownAt` and derivative `expiresAt`. Binding and session keys match [CanonicalObservation.Binding](../../src/main/java/com/marketanalytics/ingestion/shadow/CanonicalObservation.java) and [ReferenceSnapshot.Session](../../src/main/java/com/marketanalytics/ingestion/shadow/ReferenceSnapshot.java). Use UTC ISO-8601 timestamps and ISO dates. No live cohort is bundled. Check source clock availability before selecting the cohort.
2. Provision the five data topics with the same partition count, explicit finite positive `retention.ms` and `retention.bytes`, and `cleanup.policy=delete`. Choose segment sizes and retention from the startup budget and measured disk headroom. Confirm the broker supports Kafka transactions, appropriate transaction-state and offset replication/minimum ISR, topic creation for Streams changelogs, and restricted ACLs. Changelogs, local disk and source retention need independent capacity. Do not point an isolated replay at operational groups.
3. With a new application ID/epoch, choose the authorized replay start. Use read-committed consumers when inspecting progress, dispositions and journal. Observe the shadow component in Actuator health and compare the Streams group offsets/lag against the source. A RUNNING client means tasks have restored assigned state; it gives no chain completeness guarantee. Check restore duration and store metrics independently.
4. Diagnose unresolved identities from safe source coordinates and reference generation. Repair the attested reference evidence and replay retained input under a new epoch. The pipeline uses a durable terminal outcome in the current epoch. It does not retry unknown mappings on task threads. If retained input starts after the needed offset, suspend the comparison and mark coverage unavailable.
5. Stop gracefully and wait for the client to leave the group or its session to time out. Reuse the same manifest bytes, application ID and epoch for recovery. Changes to partition count, placement, cohort or reference generation require a new epoch. Check restored task assignment, lag, dispositions and progress before resuming shadow observation. The legacy pipeline remains the publication authority.
6. Investigate startup down status via successful topic/config description, broker availability, ACLs and directory access. Diagnose transaction failures via Kafka metrics, transaction coordinator logs and read-committed offsets. Treat persistent source lag, stale reference evidence or disk pressure as degraded service. Restore broker or resource capacity before proceeding. Avoid resetting offsets to hide gaps.

Metrics include bounded stage/outcome counters, route counts, ingress decode latency, restore count/records/time and Kafka Streams metrics. Source identifiers are present in restricted Kafka dispositions and never used as metric labels. The [testing strategy](../architecture/TESTING_STRATEGY.md#batch-1-verification) gives isolated test commands.


Use Java 21, Maven, the existing Kafka/Redis endpoints and a PostgreSQL analytics database with TimescaleDB. [Application properties](../../src/main/resources/application.yaml) and [Compose](../../docker-compose.yml) are source of truth for current defaults. Configure datasource, Kafka bootstrap servers, Redis host/port and S1 base URL using environment variables. Keep database, Redis and bearer credentials external. Compose attaches to the existing MBDC network. A healthy Actuator endpoint and loaded master do not prove eligible synchronized options data.

Routine offline verification uses `mvn -o verify`. The live candle integration test requires `SERVICE1_LIVE_BASE_URL` and `SERVICE1_LIVE_API_TOKEN`; leave both unset for offline review. Disposable PostgreSQL repository tests require their explicit JVM opt-ins and may only run against their designated test database. Tests using embedded Kafka are local fixtures, not verified deployment behavior. [Target testing and runbook](../architecture/TESTING_STRATEGY.md)

Compose uses `ANALYTICS_LOG_DIR` as an optional host log mount and defaults to `./logs/s2`. For Maven tests, set the separate `LOG_FILE_DIRECTORY` process environment variable to an isolated empty directory. This avoids sharing a rollover directory with an existing runtime.
