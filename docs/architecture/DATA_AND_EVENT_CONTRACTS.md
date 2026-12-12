# Data and event contracts

## Managed correction replay and attribution lineage

QFAE classifies a rate response with the same series, observation date and effective date and a higher verified revision as a correction when the pinned specifications, expiry session and assumptions agree. A new rate observation with a later effective date follows the existing forward-only path. Ordinary quote updates never provide retraction authority.

Each managed scope also rotates through previously observed rate dates, one per successful refresh, using MBDC's exact-date observation endpoint. Source availability and MBDC retrieval must both precede the requested boundary. A late revision records a scope-specific withdrawal and replacement without moving the current rate head backwards. When older and current observations share IV history, QFAE removes affected samples before replay and retains the newer rate on later market cuts.

The managed reference transaction persists a V17 correction command with the old reference, exact QFAE knowledge boundary and optional replacement carry. The withdrawn reference supplies its stable scope key. The outbox publishes to the existing private `cut-work` topic with the `qfae-reference-revision-v1` header. Only the capture workers and authorized managed reference writer may write this topic. The command has no authority on public or unrelated topics.

The owner can reprice up to 32 retained chain frames inside the five-minute correction window. A correction retains the original option, spot and futures observations and their attested prefix. The prefix keeps its original knowledge cutoff. The chain envelope records the later correction knowledge cutoff. Incompatible reference evidence, missing retained captures and unsafe output can produce a compact withdrawal. A delayed ordinary cut with a revoked reference cannot replace the withdrawal in the task's retained window. V17 withholds eligible analytical as-of heads tied to the corrected reference at or after the correction boundary, including while Kafka or SQL projection is delayed. Earlier queries and observed-prefix reads retain their original semantics. A withheld SQL head can return zero rows. Consumers requiring current eligibility must apply the existing scope and lease checks.

Retained historical IV samples carry the originating rate reference. The owner can re-admit a repriced frozen midpoint quote once and keep unaffected evidenced samples under the new reference history. The managed replay rebuild withholds unproven pre-upgrade samples and samples whose inputs cannot be safely replaced outside the frame window. The same-epoch certified path can bypass that cleanup when an older restored head lacks `historyReference`. Do not qualify that upgrade path for current IV comparisons until Q-G03 is resolved. The contract IV comparison includes exact valuation IDs, `inputRateReferences`, `inputChainEvents` and its evidence digest when available. Attribution payloads carry `baselineChainEventId`, `baselineCarry`, `baselineValuation` and `currentValuation`. The parent chain envelope identifies the current revision. Where a corrected baseline is unavailable the attribution is omitted, and earlier immutable payloads remain available at their original cuts. Analytical as-of reads also fence evidenced attribution and IV comparison dependencies. Current cross-expiry assembly can resume only when all required slices satisfy current eligibility and exact-cut coherence. See [Q-G03](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#mandatory-remediation-and-disposition).

```mermaid
flowchart LR
    A[Managed reference acquisition] --> B[PostgreSQL evidence and withdrawal transaction]
    B --> C[Private cut-work acknowledgement]
    B --> D[Analytical as-of reference fence]
    C --> E[Kafka task with retained certified captures]
    E --> F[Atomic successor or withdrawal and task state]
    F --> G[Independent immutable SQL projection]
    G --> D
```

## Candle recovery and daily session evidence

An eligible candle correction with a missing predecessor remains in the shard's changelogged buffer. With candle evidence enabled, the same task transaction publishes a bounded job to the private epoch's `candle-evidence` topic. The read-committed HTTP worker sends the result to the owning shard partition before acknowledging its job. The shard verifies canonical ID, provider, exact bucket, anchor correction ID, sequence and every before image before applying the recovered prefix. Sequence zero can use correction one's stored before image. Outbox evidence carries no inferred original Kafka coordinate or historical knowledge timestamp. Current affected shadow windows with an unresolved slot withhold calculations. Older immutable revisions retain their original knowledge cut.

A daily policy uses `ONE_DAY`, explicit configured annualization, and MBDC's verified session evidence. The owning task also schedules calendar-only checks for retained cuts, with at most 512 watches, up to 16 inspected per 30-second pass and at least five minutes between requests for the same cut. It uses the same private evidence worker, exact market cut and a later knowledge boundary. QFAE checks every intervening calendar date and trading slot, including special and shortened sessions. A later attested closure or closing time that contradicts the cut produces an unavailable successor. An HTTP failure or missing calendar coverage alone supplies no authority to supersede earlier evidence. Daily output carries immutable calendar evidence IDs and candle revision evidence. The existing higher-timeframe source's `ONE_DAY` records must carry exact session boundaries.

## Certified analytical correction and current epoch

A private certified command can carry a RevisionAuthority with a predecessor chain event ID, a SHA-256 digest of independently verified dependency evidence, its earliest knowledge instant and a REPLACE or WITHDRAW action. Only a separately authorized writer to the certified input may assert internal correction authority. Ordinary request and admission topics reject the statement. Broker source fencing is independently required. The cut worker validates that the referenced event is the current retained head for the same market cut, scope and policy. A conflicting or stale predecessor cannot select a branch, and ordinary same-market refresh cannot reactivate an authoritative withdrawal.

Incompatible certified requests carrying the same applied authority digest trigger `CONFLICTING_AUTHORITY_OR_CAPTURE` and withdraw the retained head and its contract children. The previous committed events remain immutable. An independent authority statement can subsequently reconcile the withdrawn head.

A certified correction also reconciles retained cuts whose attribution used the corrected chain as its baseline. The task preserves each dependent's original pricing inputs and either uses the corrected baseline or omits the unavailable attribution. The analytical as-of and current SQL reads withhold dependents that still cite an invalidated baseline while reprojection is pending.

Certified valuation corrections invalidate retained midpoint samples identified by their originating chain event. A corrected pricing calculation can re-admit the original quote once. Dependent comparisons carry `inputChainEvents`, and V18 fences them until repaired. Internal dependency-only refreshes preserve valuation eligibility when the reconstructed pricing itself remains eligible. When invalidating a retained history, QFAE excludes samples created before event lineage was recorded because their predecessor cannot be verified.

The chain and per-contract revisions publish in the existing Kafka transaction. Invalid inputs, deadlines and oversized outputs with a verified predecessor use a bounded compact withdrawal. If the compact record itself cannot be serialized or committed, the input transaction fails and remains replayable. SQL can observe the invalidation only after its chain projection catches up. Downstream readers should check their own committed prefix and current SQL epoch status. The authority applies to one market cut and does not establish that a different future-market cut is a revision of that observation.

V16 requires an explicit active registration for a current scope. An unregistered or inactive epoch or a missing managed head is ineligible. An approved unmanaged scope can use its pinned carry. Historical analytical and observed-prefix reads retain their own boundary semantics.

## Managed reference eligibility and withdrawal

For opt-in automatic NSE derivatives cohorts, QFAE acquires the recorded MBDC option specifications, a validated INR rate with explicitly continuous compounding, and the expiry session. A lot, tick, token or session mismatch with the pinned cohort withholds eligibility. QFAE records observed upstream timestamps separately from its local acquisition boundary in V14. The live point-in-time cutoff must be at or after the local acquisition. This is evidence of QFAE acquisition, while exact consumer receipt remains unknown.

Reference evidence changes revoke the earlier scope-specific reference ID. The current SQL chain and contract reads check the active lease and rate reference. A durable PostgreSQL withdrawal row precedes its Kafka lifecycle notice. The notice has stage `reference`, disposition `WITHDRAWN`, a Kafka key equal to the projected scope, and request ID `mbdc:<evidence-id>`. Reasons include `REFERENCE_SUPERSEDED`, `REFERENCE_UNAVAILABLE` and `EXPIRED`. Deduplicate by scope and reference ID. Match that ID to the event carry rate reference. A downstream current consumer must also apply the exact expiry carried in each contract payload. The original projection records, as-of selection and observed-prefix evidence are preserved.

V15 assembles current exact-cut term structure only when every requested expiry has the same underlying, venue, observed spot, generation, policy, yield convention and cuts. It uses each expiry's own referenced rate and excludes expired, unverified and unavailable slices. Existing historical V11 reads retain their compatibility rules.

## Candle correction authority and current contract eligibility

Recurring normalized quote observations have no upstream retraction or correction operation. A candle correction can revise its own realized-volatility windows when the decoder verifies its bucket, provider and canonical mapping, and the shard matches its before image to the retained predecessor of the next sequence. A sequence gap waits in a journaled, per-bucket buffer of at most 32 observations. The shard emits an explicit overflow disposition. Once the gap resolves, the shard applies the verified candidates in sequence using a knowledge cut at reevaluation. Identical candidates deduplicate. Incompatible equal-sequence revisions withhold affected statistics and publish a conflicting volatility successor.

The volatility worker compares the ordered slot evidence per provider, market cut and calculation policy. A higher verified sequence can change statistics without a coverage gain. Unrelated slots and policies have separate identities. Volatility output remains shadow-only and ineligible for model use while original-source completeness is unattested. This candle authority does not authorize rewrites of quote-based chain analytics or existing IV samples.

V13 adds `shadow_current_contract` with the V12 scope, policy, instrument and exact cut arguments. It returns a current status and eligibility alongside the untouched immutable event payload. It requires parent and child eligibility, withholds at and after exact expiry, and preserves unresolved or tied results as no row. Historical and observed-prefix readers retain their separate semantics. Consumers requiring current eligibility must consult the new result fields rather than interpreting the original payload flag as a current decision.

## Immutable contract outputs and observed prefixes

V12 projects the original contract event from the private read-committed contract topic into `shadow_contract_observation`. Chain and contract projections use separate offset groups and may arrive in either order. The immutable analytical read joins the stored contract event to a unique chain head under the requested policy. The older chain-leg extraction remains available for compatibility. A missing child projection withholds the full contract record. Projection of an identical event is idempotent and conflicting content is rejected.

The observed-prefix read requires the caller's read-committed exclusive Kafka position for the declared topic incarnation, partition, canonical contract, scope and policy. The caller must attest topic identity independently. The result is ordered by analytical cuts inside that observed prefix. A missing boundary, projection lag, unresolved parent, or ambiguous head withholds use. Kafka offsets do not establish when a prediction consumer saw a record in wall-clock time.

The live midpoint comparison now includes a content digest over its policy, target valuation, and exactly the sorted prior valuation samples it compared. The compact input valuation IDs accompany the digest. Contract revision IDs incorporate this evidence digest, and stored predecessor IDs refer to the actual previous contract events. Analytical revision identities still distinguish different eligible inputs and policies. Fresh-epoch replay requires preserved observation and knowledge evidence to be comparable.

## Contract lifecycle and as-of reads

Each accepted chain revision publishes one `CONTRACT_ANALYTICS` record for each expected member, including `MISSING_OBSERVATION` or `UNAVAILABLE` records with no leg. A present leg on a partial cut is `INELIGIBLE`. These states describe that cut and leave historical revisions intact. Same-cut evidence improvements link to the prior chain and to the prior contract event when that member was expected. A newer cut may be unavailable and must not be interpreted as a successful refresh or as retroactive annulment. Revision authority cannot be inferred from a lower coverage count. MBDC candle corrections carry their own bucket-level revision lineage separately from quote snapshots.

The worker validates and encodes the chain and all contract records before forwarding any of them. Kafka forwards, revision state, live IV history and completion are owned by the same Streams task transaction. Record sizes are capped at 512 KiB for the chain, 32 KiB per contract, and 2 MiB for the encoded set. Consumers must use read-committed and deduplicate event IDs. `inputKnownAt`, calculation time, and the two cuts have separate meanings. Exact durable availability remains null. Consumers must resolve the parent chain and apply their own recorded visibility cutoff before point-in-time use.

V10 functions `shadow_chain_as_of` and `shadow_contract_as_of` require scope, policy and exact market and knowledge bounds supplied as epoch-second/nanosecond pairs. Chain reads return up to two tied heads; a tie is unavailable for selection. Contract reads extract only from the selected head, with no fallback on a missing leg. The as-of bound reconstructs analytical knowledge and does not establish historical Kafka or SQL visibility. Each policy is an independent read scope. Consumers must pin their declared policy. V11 composes existing local ATM observations only when every expected expiry has one eligible head at the same exact market and knowledge cut, under the same scope context and carry evidence. It retains ATM origin and existing total variance. It applies no extrapolation or forward filling.

The live midpoint-IV comparison is based on retained exact-contract, same-model, same-reference and same-policy samples. Revaluing a quote preserves one history sample. Regressing market, knowledge or observed-quote times withhold comparison. Sparse histories return insufficient history and a count, without a numeric rank. The sample is eligible only on a causally complete chain with a usable midpoint inversion.

## Contract-level shadow observations and revision reads

The private `v2-contract` topic carries schema 2 `CONTRACT_ANALYTICS` JSON keyed by canonical option UUID. Each available leg of a published chain revision is emitted from the same Kafka Streams task transaction as that revision. It carries the existing leg's strike, side, expiry, venue, contract specification, input, premiums, Greeks and book, plus spot and carry provenance. No valuation is repeated. Its event ID is scoped to the output topic and its revision derives from the chain revision and contract UUID. The chain lineage fields refer to chain events, including supersession. Absent legs have no contract record and are accounted for by the chain's coverage. Eligibility inherits the conservative chain gate. Use read-committed consumers and deduplicate by event ID. These records have shadow authority.

SQL V9 exposes revision heads and two read views over immutable observations. Filter by scope and policy ID. `shadow_chain_latest_revision` returns the newest market and knowledge cut, including unavailable results and all tied heads. `peer_count` exposes equal-cut ambiguity. `shadow_chain_latest_eligible` returns a row only when the current head is both unique and eligible. A later unavailable or ambiguous cut withholds the row rather than falling back. Explicit supersession removes the parent from the read heads without deleting it from history. The existing latest-payload table remains available for compatibility.

## Retained source prefix contract

The causal attestor samples last stable offsets using read-committed broker queries. It waits for the application group to cover the visible source prefix, then samples and waits for the journal, context and shard inputs in that order. Offset gaps from aborted transactions or control records require no synthetic data record. A bounded visible-tail scan produces the required shard data position, independent of trailing control offsets. The attestation checks pinned IDs, partition membership and retained starts across all stages.

The proof applies only to broker-retained data and QFAE's recorded UTC knowledge-time domain. It does not guarantee provider emission or pre-retention history. Restrict the certified topic's writes to the attestor and its internal fan-out path. Ordinary cut requests cannot assert this proof.

A shadow CHAIN_ANALYTICS envelope can pass point-in-time eligibility for a complete configured cohort with applied causal fences, aligned eligible context and selected required IV and quantities. Authority stays SHADOW. Durable availability remains null. REALIZED_VOLATILITY carries finalized or corrected intraday window revisions, actual matched-slot coverage and supersession. Those outputs have no independent source-prefix certificate.

`futures[].basisChange` contains the signed INR/unit delta and INR/unit/s velocity against the latest compatible prior cut retained by that worker. Its baseline cut, futures trade time and both baseline source observations are explicit. It is null when the comparison evidence fails; it is independent of the older-to-newer-maturity calendar spread within a cut.

V8 accepts an equal-cut repair with an existing predecessor in the same logical scope and calculation policy. A unique successor constraint rejects forks. Old parent replay cannot undo a repair, and a repair cannot replace a newer market/knowledge cut. Event identity is epoch-scoped, while the versioned revision hashes canonical sorted determinants without wall-clock timestamps, deadline or shard-progress diagnostics.

## Batch 4 private chain shadow envelope

This is an opt-in schema 2 `CHAIN_ANALYTICS` candidate. The private `<namespace>.v1.<epoch>.v2-chain` topic is keyed by canonical underlying, exchange, segment and exact ISO expiry instant. The work topic uses the same scope key so consecutive cuts for a scope share a task. `authority=SHADOW` applies to every current result. Point-in-time eligibility follows the retained-source prefix contract above. Legacy authority is separate. The supported consumer fixture deserializes the actual emitted envelope.

`cutoffAt` is the requested market cut, `knowledgeCut` is the availability horizon for selection, and `inputKnownAt` is the maximum known time of the selected dependencies and supplied evidence. `calculatedAt` is a processing clock. `durablyAvailableAt` is null because the producer supplies no post-commit availability proof. Original observation identity, clock and source topic/partition/offset appear in each leg, context and applicable baseline. Scope, cut times, evidence, formula/configuration and input/result determinants distinguish analytical revisions. The event ID is stable for an identical revision within the same output topic and epoch. Kafka retries and the SQL projection use the event ID.

The grouped payload contains contract strike, premiums, spread, midpoint and microprice in INR per underlying unit, decimal IV, unscaled spot-coordinate Greeks, and source-specific inversion status. Vega per point in the gross view scales raw Vega by 0.01. Numeric quantities carried as strings on the leg preserve exact raw i64 values. Published OI is unsigned. Lot conversion requires explicit effective unit evidence, and gross exposure is grouped by option side. A decreasing session cumulative volume suppresses the delta with `RESET_OR_REVISED`. Local surface ATM can be available when `surfaceCompleteness=PARTIAL`. A synthetic run with one call OI of 20 and one put OI of 10 emits observed PCR `"0.5"`, and can still report `SOURCE_PREFIX_UNATTESTED`.

Synthetic excerpt from the contract fixture, with only the coverage fields shown:

```json
{
  "schemaVersion": 2,
  "eventType": "CHAIN_ANALYTICS",
  "authority": "SHADOW",
  "completeness": "PARTIAL",
  "eligibleForPointInTime": false,
  "reasons": ["SOURCE_PREFIX_UNATTESTED"],
  "payload": {
    "coverage": {"expected": 2, "observed": 2, "eligible": 2, "missingShards": 0,
      "sourcePrefixVerified": false, "cohortScope": "CONFIGURED_MANIFEST"},
    "observedOiPcr": "0.5",
    "surfaceCompleteness": "PARTIAL"
  }
}
```

Reusable exact scenario values and attribution model changes are computed per unit in this grouped shadow view. Attribution uses selected second-order terms and labels market calibration at both endpoints. The current path publishes no separate exposure, scenario, attribution or instrument event and sets no supersession lineage. It has no Service 3 runtime consumer.

Capture consumption and private Kafka publication are transactional within Kafka Streams EOS v2. A separate optional read-committed listener writes the immutable event and strictly newer latest projection in one JDBC transaction before listener offset acknowledgement. Replays with the same ID and immutable payload are idempotent, and payload conflicts stop that projection. Rebuild is limited to retained output. V7 and the Kafka transactions establish no cross-system atomicity.

Caller-owned valuation results retain their original knowledge cut. IV history and surface observations carry that cut as availability evidence. Surface composition requires the exact same declared cut, expiry, model, and source within a slice, plus compatible venue and carry reference families across expiries. Parity uses matched venue, segment, expiry and cuts. Observed futures valuation requires an effective expiry instant equal to the option maturity. These checks operate on internal calculation results.

The public legacy volatility snapshot remains a live serving projection. Its regime percentiles reflect bounded in-process arrivals. Its front ATM minus recent RV field remains descriptive across different horizons. Use the point-in-time cohort and matched-horizon APIs for reproducible comparisons.

Prompt 7 keys the private shadow journal by the upstream Java event UUID so one router dedup owner sees a conflicting canonical identity. The routed observation retains the original coordinate and canonical binding. Existing quote-ordering and correction sequence rules remain authoritative after repartitioning; older quotes may now be more visibly outside the bounded history. Progress distinguishes durable receipt from retained shard history. Apply a fresh epoch for the key/fingerprint change. Canonical quality carries the effective expiry instant. Source schema and public analytical topics stay on their existing contracts.

Batch 2's internal result separates observed premiums, repricing against the same calibrated volatility, and independent or assumption-based valuation. The existing legacy theoretical-price field carries the market-calibrated reprice for successful results and can be unavailable in response diagnostics. Failed and zero-limit IVs never enter the existing positive-IV publication path. The v2 publication cutover remains separate.

Prompt 5.1 checks candle eligibility over the entire bucket. A contiguous binding and session must cover it, including the instant immediately before the exclusive end. The dedup window uses recorded S2 availability, while the fingerprint includes upstream timestamp facts independently of local/Kafka delivery. Use a fresh epoch for this change. The shard owner verifies logical placement and context-envelope ancestry. The frozen Rust sidecar publishes a distinct v3 schema to `marketdata.rust.sidecar.live`; it remains outside the Java observation path. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Batch 1 shadow wire contract

The approved upstream inputs are pinned to MBDC `b71d687e99ec9f610468795cbdced3d20a46358e`. The implemented decoder admits `marketdata.ticks.normalized`, `marketdata.candles.1m`, `.5m`, `.15m` and `marketdata.candles.corrected`; all use envelope schema 1. Frozen source config declares 16, 8, 8, 8 and 4 partitions respectively. Deployment describes actual topics on startup. System, upstream DLQ, and dataset manifest/revision streams have separate responsibilities and are outside this observation topology. [Frozen contract audit](../integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md)

A UUID key corroborates the supplied canonical ID. Only the verified `kite:<token>` fallback supplies provider context from the key. Token, source key, event ID, schema, producer instance, trace ID and Kafka coordinates are retained. The validated binding includes its provider, underlying, spec version and derivative descriptors. Exchange, last-traded, upstream ingress, publication, Kafka and S2 clocks use distinct fields. Unsupported provider time stays null. Local known-at establishes S2 availability only. The strict shadow profile admits genuine exchange-clock quotes and closed non-synthetic eligible bars. A fallback quote can be journaled with its quality reason without entering state.

| Topic under `<namespace>.v1.<epoch>.` | Producers, consumers and key | v1 content |
| --- | --- | --- |
| `journal` | Ingress → router, canonical UUID | Plan fingerprint and typed canonical observation. Quote, candle and correction bodies retain their corresponding source fields. |
| `disposition` | Ingress → restricted operational review, source topic/partition/offset | Reason, nullable source ID/schema, digest, reference generation and replay-after-repair indicator. Raw payloads stay in the restricted upstream source. |
| `context` | Router → context owner, underlying UUID | Versioned canonical envelope for eligible spot/futures observations. |
| `shard-input` | Router/context owner → shard owner, `partition\|epoch\|underlying/expiry/bucket` | Observation, routing fingerprint, stage coordinate and context coordinate where applicable. |
| `progress` | All stages → operational/coordination consumers, stage/topic/partition/route | Processed Kafka position, source lineage, epoch and durable outcome. No assertion of exchange event-time coverage. |

Data topics are pre-created, have the same count specified by the plan, and require finite delete retention. Changelogs belong to the stable group `<namespace>-v1-<epoch>`. Every stage commits Kafka offsets with that stage's outputs/state under EOS v2. External persistence and Service 3 v2 are outside these transactions. Duplicates remain in the canonical journal with a router decision. Rejection or unresolved inputs receive a disposition. A correction sequence is local to the canonical contract, qualified provider token, frame and bucket. An original has sequence zero. Missing idle-partition evidence remains unknown for any future coordinated cut.

Store names are `ingress-epoch-contract-v1`, `router-epoch-contract-v1`, `context-epoch-contract-v1`, `shard-epoch-contract-v1`, `source-identities-v1`, `context-latest-v1`, `quote-timelines-v1`, `quote-counts-v1`, `candle-versions-v1` and `route-progress-v1`. The shard prefix is the next position of its own input partition. A route or source offset does not prove complete exchange event-time coverage.


Baseline S1 topics and payloads are frozen. The [wire audit](../integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md) is authoritative for field-level source behavior and example fixtures.

## Ingress and S2 Kafka topology

| Source | Handling |
| --- | --- |
| `marketdata.ticks.normalized` | v1 TICK_NORMALIZED, key canonical or `kite:<token>`, nonce envelope event ID and payload token, nullable canonical and provider field absent in common live wire. Validate metadata/payload consistency. Resolve provider from approved channel/master evidence or unavailable status. Use observed exchange/last trade/receipt and timestampSource independently. |
| `marketdata.candles.1m/.5m/.15m` | v1 closed bars with deliberate timeframe routing, OHLC/OI/tickCount and synthetic/closed flags. HTF optional only with verified deployment. Scope synthetic/missing bars as in Prompt 3. |
| `marketdata.candles.corrected` | v1 before/after with correction ID and sequence, conditional operating support. Dedup logical correction independent of envelope nonce and apply monotonic bucket version. |
| `marketdata.system.events`, `marketdata.quality.dlq` | Bare status/quarantine forms. Lifecycle hints and metrics only. Do not treat either as eligible quote input. |
| `marketdata.historical.dataset-manifest`, `marketdata.historical.research-dataset-revision` | Manifest nested schema 4 and bare research revision, both deterministic IDs. Use as discovery hints with REST reconciliation; internal archive topics excluded. |
| S1 REST | Authenticated active instruments, schedule, canonical scoped research data/export, coverage/quality/lineage and point-in-time available rates. Missing evidence emits reasoned quarantine or unavailable results. No cross-service SQL or modification of upstream topics/DB. |

### Proposed S2 topic families

Initial sizing (subject to release benchmark and infrastructure authorization). All S2 data topics enforce ACL and version validation. `<epoch>` suffix is required on explicit partition-map streams after route expansion; v1 here is internal schema, independent of public S3 v2. Group/app IDs distinct by role plus environment and epoch. Use canonical UTF-8 keys with explicit escape-free encoding or schema-defined length prefixes.

| Topic | Key, partitions initially, retention intent | Work/consumer groups |
| --- | --- | --- |
| `qfae.observation.v1` | canonical UUID or provider-qualified unresolved identity only in exception channel. 16, ≥48h plan subject to capacity. | Ingress Streams `qfae-ingress-v1` validates and journals all admitted facts. Routing `qfae-router-v1` keys option facts to partition map, context facts to canonical underlying owner. |
| `qfae.context.v1`, `qfae.shard-input.v1.<epoch>` | 8 by underlying context; 16 by explicit shard partition mapping. Log session/control/reference versions and routed observations, retention ≥ recovery and shadow cut. | `qfae-context-v1` emits admissible context versions/progress to subscribed shards; `qfae-shard-v1-<epoch>` owns local state and recorded scheduling. |
| `qfae.chain-cut.v1.<epoch>`, `qfae.chain-partial.v1.<epoch>` | 8 coordinator partitions keyed underlying/expiry. Cut commands enter through routing; replies include same-cut partial ID and shard/version. 48h planning. | `qfae-chain-v1-<epoch>`; retain expected sets, deadline, immutable completions and correction lineage. |
| `qfae.expensive-work.v1` | 8 by scoped job key; immutable input refs or bounded payload. ≥ job retry SLA plus recovery margin (48h initially). | `qfae-expensive-v1` scaled separately. Large historical job data stay out of Kafka. |
| Managed state changelogs / repartitions | Per app/store epoch. Compacted where appropriate; tombstones retained through max restore time. Configure topology naming and compaction explicitly. | Restore in `read_committed`, preserve transaction window and offsets. |
| `qfae.v2.instrument`, `qfae.v2.chain` | 16 canonical instrument, 8 underlying+expiry/chain scope. Append-only. 7d planning subject to S3 lag/rebuild evidence and disk. | S3 v2 later, S2 query projection groups. Types below. |
| `qfae.v2.dataset-ready` | Dataset ID, 4, 30d planning | Manifest outbox; consumer reconciles via REST. |
| `qfae.quarantine.v1` | Source record identity, 4, 14d planning | Bounded reason codes, source coordinate/hash and restricted replay locator. Separate unresolved retry intent with TTL and audit outcome. |

Transactions include sends and consumed offsets at each Kafka stage via Kafka Streams EOS v2. Consumers including projections use read_committed for S2 transactions, producer ack all with idempotence, version-tested commit intervals starting at 25–50ms, bounded in-flight and delivery timeout, and adaptive batching/compression after measurement. Start interoperable Snappy for S3-facing data if fixtures confirm codec support, compare LZ4/Zstd for internal traffic. No group falls back automatically to an older processing epoch or latest offsets after retained-source loss. Restore committed store state first. On transient failures pause/retry boundedly within healthy poll/transaction limits and resume; invalid input is quarantined durably without endless retry. Durable topic-to-topic progress markers and transactional gates protect handoffs; ordering exists only within partition. Events on different topics are correlated through explicit versions, cutoff and refs. Source Kafka logs store 48h ticks per frozen defaults; the journal aids replay across S2 outputs but cannot recover earlier S1 gaps. Consumer retention expiry is an explicit recovery exception.

Legacy defaults remain `analytics.instrument.pricing`, `analytics.instrument.greeks`, `analytics.instrument.liquidity` and `analytics.options.chain` where deployed. Versioned new topics remove token identity ambiguity. Use shadow S3 fixtures and one active source for each semantic version after consumer acceptance. Dual publication, if required during validation, is to distinct consumer groups or identity-aware consumers with explicit version selection.

## Public v2 envelope

| Field group | Contract |
| --- | --- |
| Identity | `schemaVersion: int=2`, `eventType: enum`, `eventId: UUID`, `logicalKey: string`, `productType: enum`, `canonicalInstrumentId: UUID?`, `underlyingId: UUID?`, `scope: object` with venue, expiry ISO local date, strike decimal, optionType CE/PE and effectiveSpecVersion where applicable. Instrument output requires canonical identity; dataset output uses manifest scope. |
| Time and lineage | `eventAt, cutoffAt, inputKnownAt, calculatedAt: ISO-8601 UTC Instants`, `timeMode: LIVE/AS_KNOWN/CORRECTED`, `inputs: array` of source topic/partition/offset or immutable source dataset/row ref, eventId, source timestamps/provenance and provider/token binding where known. Use `inputManifestRef` with digest for large cohorts. `inputKnownAt` is evidence-based maximum known input time, null if unknown. Publication append time and consumer receipt are separate. |
| Model and revision | `modelId, formulaVersion, calculationConfigHash, referenceSnapshotId, universeVersion, topologyEpoch, sourceDatasetId?, sourceRevisionId?, snapshotId?, correctionId?, correctionSequence?, supersedesEventId?`. References include valuation input values or an immutable manifest capable of exact reconstruction. |
| Quality | `validity`, `convergence`, `freshness`, `completeness`, `origin`, `reasons[]`, `sampled`, `intervalMs?`, `eligibleForPointInTime: boolean`, `coverage?: {expected,observed,eligible,missingShards}`. Invalid vs missing vs unsupported vs estimated explicitly separated. A corrected/stale result cannot accidentally be enabled for as-known joins. |
| Values | Payload discriminated by eventType. Decimal value and price scale/unit explicitly represented (JSON decimal strings for monetary precision), i64 identifiers/counts encoded as canonical decimal strings where JavaScript precision risk exists. Nonmonetary dimensionless double numbers finite only. JSON null if unavailable, never NaN or implicit zero. |

Stable logicalKey = canonical scope + type + mode + cutoff/schedule policy. Immutable eventId derived from canonical serialization of logicalKey, ordered input/revision digest, formula/config/quality contract version and applied correction. Use UUID namespace + versioned SHA-256 derivation or canonical hash-derived UUID, with cross-language fixtures. Retry and runtime time fields excluded from identity. `supersedesEventId` records official correction/recalculation linkage; differences in config create separate series. Projections must reject stale source version using comparator (mode/series, event cutoff, appropriate correction/version), never timestamp-only overwrite or infer order from a UUID. Tie conflicts emit diagnostics.

Initial vocabulary for v2: `validity` = VALID/INVALID_INPUT/EXPIRED/UNAVAILABLE; `convergence` = NOT_APPLICABLE/CONVERGED/ZERO_VOL_LIMIT/OUTSIDE_BOUNDS/UPPER_LIMIT/BRACKET_MISS/NON_CONVERGENT; `freshness` = FRESH/STALE/UNSYNCHRONIZED/UNKNOWN; `completeness` = COMPLETE/PARTIAL/UNKNOWN; `origin` = OBSERVED/DERIVED/ESTIMATED/ASSUMPTION_SCENARIO/UNAVAILABLE. Side IV cells can carry their own status and diagnostics. A correction is lineage plus supersession, independent of quality. Derived latest snapshots carry the requested slot and actual cut, plus intentional sampling policy. Eligibility for point-in-time use requires supported known-at evidence within the requested cut, and is false if any mandatory input is unavailable. Consumers preserve unknown enum values for diagnostics and disallow them for eligibility until supported.

| Event type | Payload fields and units |
| --- | --- |
| OPTION_VALUATION | Model price and intrinsic bases INR/unit, premium quote source, bid/ask/mid and eligible last-trade price/age; per-premium-side IV decimal with residual INR/unit, bracket, convergence; Greek vector raw named model coordinates and unit convention, day/point views optional. Group coherent pricing, IV and Greeks into one result; typed null for unavailable subvalues. |
| FUTURES_ANALYTICS | Maturity/leg refs, spot, observed futures and parity/theoretical forwards (INR/unit or points), basis/relative/annual simple/log carry and spread/roll context. |
| REALIZED_VOLATILITY / IMPLIED_SURFACE | Series/window/cadence, sample count, variance vs annual vol and units, overnight coverage; surface expiries, strikes or log-moneyness, forward, observed or estimated variance points and diagnostics. |
| CHAIN_ANALYTICS | Sealed generation/cut, covered/expected universe, strike/expiry summaries, quote/IV status aggregates, OI/volume units, PCR and straddle summaries. Bound payload; paginate/manifest large strike grids. |
| MICROSTRUCTURE | Quote values, depth count, spread/mid/microprice and relative spread/imbalance, age and volume baseline status. |
| EXPOSURE / PREMIUM_ATTRIBUTION | Gross named exposure convention, optional explicit signed scenario ID; exact model and Taylor change, components, market change and separate residuals, currency per unit and optional verified lot scaling. |
| ANALYTICAL_DATASET_READY | Dataset and revision IDs, input pin list or manifest, time mode, coverage, immutable part checksums, createdAt, eligibleForPointInTime flag and authenticated discovery URI. Zero row count explicit. |

## Storage ownership, lifecycle and reads

| Data | Authority and reason | Retention and shape |
| --- | --- | --- |
| Live admitted facts, context, owner history | Kafka observation/route logs + compacted changelogs; local stores materialize owner views | Proposed 48h hot journal starting point, bounded clocks/windows and expiry tombstones. Source references within retention or captured manifest for reproducible longer storage. Recovery from logs, no Redis lock. |
| Published live output | Kafka durable result log; at-least-once projection into S2 Timescale keyed by immutable event ID/time and scoped indexes | User-facing history sampled to declared cadence and quality. Proposed 7d Kafka, 30d hot S2 query projection pending budget and retention approval. Long-term selected datasets in Parquet. No per-CDF outputs or every-scalar long-term storage. |
| Latest queries | Redis optional latest + sequence comparator and bounded TTL; DB projection or unavailable on miss | Cache per scope/family, session/day TTL candidate; exact reproducibility from durable references. No unauthorized overlap with S1 or S3 namespaces. |
| Configuration, leases, history and catalog | PostgreSQL S2 schema. Isolate ACL, pool, statement timeouts, storage quotas, indexes on jobs/status/lease and dataset/revision | Persist sealed manifests and versioned configs, immutable versions; archive policy approved before deletion. |
| Historical results | S2 Garage bucket Parquet objects and sealed PostgreSQL manifest, immutable files | Partition by dataset/revision, date range, product bucket as justified. Start 128 MiB target with row groups and weighted coalescing; preserve schema, checksums and compressed file sizes. Conditional S2-owned Iceberg if scan/version requirements justify it. |

Batch output PostgreSQL transaction seals manifest and enqueues dataset-ready outbox; publish only after objects confirmed and visible. Stale leases cannot finalize a part. An upload followed by failed commit leaves inert staged parts for audit/approved cleanup. Historical offset and live Kafka transaction never claim distributed atomicity with SQL/object storage. Projection upsert and idempotent receipt are one DB transaction, then offset durable-prefix commit; timeout ambiguity resolved by lookup/retry on same ID.

Required APIs are existing latest analytics/chain/liquidity reads, optional latest surface read after P1, `POST /api/v2/analytics/replays` with idempotency key and bounded cohort, job status/cancel, dataset revision discovery and bounded Parquet export/read. Initial JSON page max 200 and no bulk REST; asynchronous download metadata contains expiry and authorized scope. Role-based service credentials separate readers, replay submitters and operators. Health probes report dependency and restore status without secrets. Read-only cohort discovery and redacted diagnostics are bounded. [Recovery and tests](TESTING_STRATEGY.md).
