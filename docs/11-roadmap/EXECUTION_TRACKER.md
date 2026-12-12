# Execution tracker

## Pre-10.2A targeted review

- [x] Verify both published F2 revisions, local working-tree integrity and the F2 closure archive. The [current scope assessment](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#pre-102a-scope-decision) records the per-gate re-evaluation and evidence levels.
- [x] Inventory provider constraints, Service 3 dependencies, and [representative workloads](../architecture/PERFORMANCE_ARCHITECTURE.md#pre-102a-qualification-workload).
- [ ] Close strict series rate selection (Q-G01), incomplete daily correction reconciliation (Q-G02) and restored legacy IV lineage (Q-G03) under separately authorized remediation. Verify the representative two-service cohort and restart path (Q-G04).
- [ ] Start Prompt 10.2A after the correctness conditions in the [roadmap](../architecture/IMPLEMENTATION_ROADMAP.md#pre-102a-decision-and-order) are met. Historical bulk replay (Q-G05) stays in Prompt 11.

## Prompt 10.1-F2 managed analytical corrections

- [x] Verify local and remote baselines. QFAE started at `58673a2bf949efc62b3eb68f00528dc450fdce46` and MBDC at `fe8c35c646c8ac9dce1f49f003afe6994b464fc2`.
- [x] Establish QFAE regression baseline with isolated Kafka and PostgreSQL. 182 passed, five skipped, zero failures or errors.
- [x] Connect verified MBDC rate revisions to the scoped correction outbox, frozen-input Kafka recalculation, IV history and attribution succession. Add a known-correction SQL fence for missing or unprojected replacements.
- [x] Verify the V17 upgrade, isolated Kafka transaction abort and retry, bounded IV supersession, premium attribution lineage, and two-expiry fail-closed selection against an actual PostgreSQL database.
- [x] Verify interrupted running-app recovery within the capture window. The synthetic MBDC rate revision produced two durable scoped withdrawals, 12 same-market chain successors across two expiries, 10 repaired attribution outputs, and 24 contract successors after a hard stop. PostgreSQL returned all 12 original and all 12 corrected heads at their respective knowledge boundaries. Seven Kafka positions were preserved or advanced, including the source position at 282.
- [x] Verify missing retained evidence. An earlier fixture delivered both withdrawals with zero reconstructed successors outside the five-minute capture window.
- [x] Extend the running fixture past the live IV minimum. The controlled sequence produced 60 available comparisons before another verified MBDC rate revision and 30 available repriced comparison successors after it.
- [x] Complete QFAE regression with the isolated Kafka, PostgreSQL, and load opt-ins. Of 188 discovered tests, 184 passed, four skipped, and none failed or errored. All three independent oracle outputs match F1. Offline Spring Boot packaging passed in an isolated staged-tree export.

The final concurrent 2,000-source-record ingress smoke offered 657.3/s, committed 597.7 shard dispositions/s (about 298.9 input equivalents/s at two shards), and measured 5.10 s p99. An earlier run offered 999.6/s, committed 904.9 shard dispositions/s, and measured 2.63 s p99. These runs do not isolate the cause of the difference. Sustained capacity and full analytical throughput remain unqualified.

### F2 closure

- [x] Add shard-owned calendar rechecks that can correct a retained daily window without another candle. A witnessed closure withholds the prior valuation at the later knowledge cut.
- [x] Add the narrow MBDC exact-date rate endpoint at `80ebf35f2988bbca402658c9284dfc5c73e76418`. QFAE acquires verified earlier-date replacements independently of the active lease and introduces V18 for the historical lookup and IV lineage fence.
- [x] Reconcile retained midpoint comparisons and their explicit chain-event lineage after certified valuation supersession. A correction can remove a prior sample or re-admit it once from eligible pricing inputs.
- [x] Verify historical correction through a two-instance Kafka ownership handoff, in addition to the earlier hard-stop running-app evidence.
- [x] Verify QFAE with the real PostgreSQL and Kafka opt-ins. The final run discovered 189 tests, passed 185 and skipped four, with zero failures or errors. Packaging and all three independent numerical oracles passed. The concurrent ingress smoke offered 997.0 input records/s, committed 296.2 shard dispositions/s, and measured 11.38 s p99. It establishes functional throughput observations only.

The supported reconstruction uses retained, evidenced source inputs. Without those inputs the result is withheld. Provider quote snapshots still carry no native evidence of retraction. The private shadow authority and legacy serving boundary are described in the [managed correction contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#managed-correction-replay-and-attribution-lineage).

## Prompt 10.1-F1 upstream evidence

- [x] Establish clean local and remote baselines and audit correction payloads, legacy schedule and live calculation paths.
- [x] Persist identity with new outbox records and expose bounded correction plus verified calendar evidence.
- [x] Connect the private Kafka evidence worker, pending-gap state and daily session windows.
- [x] Verify focused PostgreSQL, topology, and independent numerical fixtures.
- [x] Run actual isolated MBDC and QFAE against Kafka and TimescaleDB. Verify outbox recovery, a same-group hard restart before acknowledgement, and immutable daily supersession.
- [x] Execute final QFAE, MBDC main and MBDC Flink regressions. The respective pass and skip counts are 182/5, 928/1 and 101/0.

Compatible MBDC producer revision is `fe8c35c646c8ac9dce1f49f003afe6994b464fc2`. The controlled fixture recovered corrections 1–2 and 3–4 in the owning shard. The second job resumed after an injected HTTP 503 and a hard QFAE stop. A separately controlled Friday daily close correction preserved the earlier revision and produced a successor from five recorded dates, including two explicit closures.

Legacy outbox payloads without recorded identity are unavailable through REST. Daily windows require a trusted calendar import and eligible, session-aligned daily candles within the supported retention window. This pass supplies the contract and processing path. It does not populate a production calendar or reconstruct provider history.

The candle recovery and verified-calendar consumer contract is maintained in [data and event contracts](../architecture/DATA_AND_EVENT_CONTRACTS.md#candle-recovery-and-daily-session-evidence).

## Prompt 10.1-R2C correctness remediation

Starting revisions QFAE eee7b843f49919038cdd9cb43c009001bd840d9a and MBDC d6d4048bffe0fe7ca4aff3ae6ac228c51397ec5f.

Compatible published producer revision `a7f5380f9b12198c478832cc3dfe7bd8703013e2` supplies the authenticated bounded batch and working risk-free-rate serialization.

| Findings | Implemented change and boundary |
| --- | --- |
| R2C-01 to 03 | Certified predecessor-anchored internal corrections and compact chain/contract withdrawals. Missing predecessors outside the retained correction window are unresolved. |
| R2C-04, 05, 10 | V16 active scope registration and managed missing-state gate. Changed pinned specs have an explicit fail-closed transition; no automatic canonical remapping. |
| R2C-06 | Ordinary verified rate progression can preserve IV comparison samples. Invalidated epochs and reference regimes are isolated; revaluation of prior samples remains open. |
| R2C-07, 08 | Retained candle sequencing remains protected. Durable missing-prefix recovery and daily predecessor integration remain open. |
| R2C-09, 11 | Scope-group retry checks projected exact-cut completion. The running two-expiry fixture returned two V15 rows after establishing exact ATM coverage and returned no rows when ATM coverage was absent. The bounded batch covered 84 and 128 contracts in PostgreSQL. Multi-cohort lease qualification remains open. |
| R2C-12, 13 | Semantic identity and point-in-time checks extend the existing isolated transaction, restoration and source fencing fixtures. The verified-empty input check preserves committed positions and strict no-reset recovery. Comprehensive failure and historical replay qualification remain open. |
| R2C-14, 15 | Running application acceptance generated automatic CE/PE and chain revisions from controlled MBDC-serialized spot, futures and option inputs. A validated MBDC rate revision generated two durable withdrawals and automatic successor valuations in PostgreSQL. Full historical predecessor, IV replacement, and operational recovery coverage remain open. |

The final isolated recovery resumed the same application group after a hard interruption. It initialized ten attested, previously unused input partitions at zero, preserved six previously committed positions without regression and produced sixteen eligible chain revisions after restoration. The integrated term query returned two coherent slices from the exact-ATM fixture.

Final application and database regression executed 179 QFAE tests with five skipped, 926 MBDC main tests with one skipped, and 101 MBDC Flink tests. The separate ingress smoke reported 231.7 committed source-input equivalents per second and 6.69 seconds p99 visibility. Sustained capacity and full-pipeline throughput remain unqualified.

See the [certified correction contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#certified-analytical-correction-and-current-epoch).

## Prompt 10.1-R2B managed reference remediation

Starting revisions MBDC `c090ece2df5e97145259a3e35881950c0b14abdc` and QFAE `0f2c56cb52b3d927956ab661cd885882c6c65bc1`. The compatible, published MBDC regression revision is `d6d4048bffe0fe7ca4aff3ae6ac228c51397ec5f`.

| Group | Remediation and remaining acceptance |
| --- | --- |
| A | MBDC orders archive claims after UPDATE and uses timezone-aware JDBC values. MBDC fixtures use relevant production migrations in dedicated schemas. QFAE fixes outbox lease binding and trigger fixture setup. MBDC full regression passed 924 of 925 with one context skip; the Flink module passed 101 of 101. |
| B | Opt-in authenticated spec, rate and expiry-session acquisition with durable lease and immutable reference evidence. The configured scope remains pinned when upstream terms are incompatible. Automatic adoption of changed mappings, tick/lot and expiry, and complete revisioned calendars remain open. |
| C and D | Managed reference authority drives scoped current eligibility independent of coverage. Reference-driven cut requests reuse causal admission and an SQL retry lease. Durable withdrawal intent remains during Kafka and projection delay. Generic non-reference supersession remains open. |
| E | Recognizable MBDC late-tick evidence can invalidate a contradictory retained predecessor. Actual MBDC audit/outbox transaction is verified. Missing earlier predecessors still require externally coordinated recovery beyond retained state. |
| F | Managed IV histories are split by verified reference ID. Old comparison payloads remain immutable. Revaluation of older samples and reconstruction of affected windows remain open. |
| G and H | The expiry-session check applies to managed option cohorts. Automated authoritative daily predecessor integration remains open. Reference-triggered cuts share an exact cut with compatible siblings. V15 assembles eligible projected expiries with maturity-specific rates. The complete multi-expiry scenario has not been exercised on the live path. |
| I | Exact expiry read and scoped withdrawals remain available. Managed scopes expire their lease and publish reference withdrawals. Cross-epoch activation and generic membership lifecycle remain open. |
| J and K | Final QFAE verification passed 180 of 184 with four skips. Tests exercised real Kafka and PostgreSQL with authenticated synthetic upstream HTTP fixtures, including a failed withdrawal send followed by retry. Three independent numerical oracles matched their recorded outputs. See the [managed contracts](../architecture/DATA_AND_EVENT_CONTRACTS.md#managed-reference-eligibility-and-withdrawal). |

The sustained 1,000 source-input/s gate remains unqualified. Reference and withdrawal paths operate on the private shadow topology.

## Prompt 10.1-R2A correction and revision integrity

Starting revisions QFAE `0e73bf46e7d1c28b31e91e4cbd82f54f028437b8` and MBDC `2967335ea98ddf0c8d930185e7fb3c05bc1e16f3`. The compatible MBDC row-lock revision is `c090ece2df5e97145259a3e35881950c0b14abdc`. Scope and remaining limits are recorded in the [event contracts](../architecture/DATA_AND_EVENT_CONTRACTS.md#candle-correction-authority-and-current-contract-eligibility).

| Requirement | Implementation and verification boundary |
| --- | --- |
| R2A-01, R2A-04 | MBDC locks the persisted candle during correction. QFAE requires before-image agreement and a contiguous sequence. Retained reordering is bounded. Quote and reference authority are separate, and ordinary broker snapshots carry no retraction provenance. |
| R2A-02, R2A-03, R2A-05 | Candle equal-coverage replacements and conflict downgrades publish immutable realized-volatility revisions. Generic quote-based chain correction and durable withdrawal after budget failure remain open. |
| R2A-06 | Existing accepted same-cut scoped withdrawals remain. V13 withholds current eligibility at evidenced expiry. Autonomous expiry events and cross-epoch lifecycle remain open. |
| R2A-07 | ISOLATED RUNTIME VERIFIED for the existing atomic chain/contract preparation, injected transaction abort and recovery. Authority-backed chain withdrawal after publication-budget failure remains open. |
| R2A-08, R2A-09 | IV preserves comparison digest and lineage and fails closed on conflicting valuation identity. Authoritative IV sample replacement requires quote correction provenance. |
| R2A-10 | History is scope/contract/policy isolated with the existing bounded sweep. Broad restoration and outside-retention recovery qualification remain open. |
| R2A-11 | INTEGRATION VERIFIED for expiry-aware V13 reads over immutable V12 revisions, including both sides of the exact expiry instant. Observed-prefix queries keep separate availability semantics. |
| R2A-12, R2A-13 | QFAE opt-in verification passed with 168 of 179 tests and 11 skips. Three independent numerical oracle outputs matched the existing references. The MBDC correction group passed five tests, including two isolated PostgreSQL cases. Separate legacy PostgreSQL checks exposed migration setup and JDBC-binding errors. |

Comparable 2,000-input ingress smoke runs measured 286.5 and 321.5 completed input equivalents/s before and after, with p99 times of 5.28 and 4.70 seconds. Both runs used the same fixture while the MBDC suite was running, and both finished with a drain after the last submission. The sustained 1,000/s gate remains unqualified. Batch 4 production authority remains unchanged.

## Prompt 10.1-R cross-service correctness

Starting revisions QFAE `0190abd80b7e9f28fe790c4a39c62246ec501dba` and MBDC `b71d687e99ec9f610468795cbdced3d20a46358e`. MBDC's controlled upstream exception is published at `2967335ea98ddf0c8d930185e7fb3c05bc1e16f3`. Batch 4 remains partially implemented.

| Scope | Remediation and verification boundary |
| --- | --- |
| A1–A4, E1–E3 | Atomic preparation and rollback remain verified. Accepted same-cut replacements now emit scoped withdrawals for removed members and link to actual prior contract event IDs. Market-source retractions, general authoritative downgrades and automatic expiry publications remain open. |
| B1–B4, I | V12 preserves the full contract event and distinguishes analytical as-of from caller-attested Kafka observed prefixes. The new contract listener checks durable and retained positions on assignment. Isolated Kafka-to-PostgreSQL integration verified both projections and clean contract listener restart. Full historical replay, cross-topic live availability, hard-process projector failure and Service 3 deployment remain open. |
| C1–C4 | IV comparison evidence deterministically attests the retained input set, target and policy. Contract event identity incorporates the digest. The task retires expired or inactive history in bounded batches. Authoritative IV sample correction remains open. |
| D1–D4, G3 | MBDC records provider-token-only revisions and exposes observed-as-of specs. Existing Kafka schemas are unchanged. Automatic reference revision ingestion, exchange-effective truth and historical daily calendar/predecessor integration remain open. |
| F1–F3, G1–G2 | Configured membership and retained-prefix boundaries remain explicit. Existing exact-cut reads remain available. Distributed multi-expiry scheduling, broader corrections and shared-cluster fencing remain open. |
| H | Existing financial formulas were retained. Independent oracle outputs match byte-for-byte. |

QFAE baseline 165 of 178 passed with 13 skips. Final combined regression passed 170 of 178 with eight skips and zero failures or errors. MBDC main baseline/final passed 882 of 883 and 883 of 884. MBDC Flink passed 101 of 101. The final ingress/fan-out smoke submitted 995.5 inputs/s and committed 1,024.3 dispositions/s at 2.25 s p99. It retained backlog and excluded analytical workload capacity. No throughput gate advanced.

## Prompt 10.1 independent review remediation

Baseline `0bc4f8db57e5c3153db331f3e70aa8a1cfa2a019`. Batch 4 remains **PARTIALLY IMPLEMENTED**. This phase preserves the separate throughput acceptance gate.

| Finding | Initial review and implementation |
| --- | --- |
| IR-25 | CONFIRMED DEFECT. Final chain envelope drives both publications. Same-cut improvement carries parent chain and direct contract predecessor references. |
| IR-26 | CONFIRMED MISSING REQUIREMENT. A completeness predicate cannot establish correction authority. Candle corrections retain their separately sequenced route. MBDC quote records have no retraction or logical correction revision. Same-cut quote or reference invalidation remains open and must not be inferred from completeness or arrival order. |
| IR-27 | PARTIALLY IMPLEMENTED. Every expected member gets a contract lifecycle record, including missing legs and chain-wide unavailable. Existing shadow epoch membership is immutable. Cross-epoch membership changes and source-authoritative revocations remain open. |
| IR-28 | CONFIRMED MISSING REQUIREMENT. Contract evidence now includes input knowledge, cut, epoch and chain revision; exact durable availability stays unknown. Source proof is resolved through the immutable parent. |
| IR-29 | CONFIRMED MISSING REQUIREMENT. V10 extracts the requested contract from the selected immutable chain. There is no second projection or duplicated payload storage. |
| IR-30 | PARTIALLY IMPLEMENTED. As-of reads require a policy and retain nanosecond ordering. Ambiguity and missing legs withhold eligibility. External active-policy selection and source-authoritative invalidation remain open. |
| IR-31 | CONFIRMED MISSING REQUIREMENT. A scope/policy/cut expression index supports as-of reads with a two-head result bound. Large-history query-plan and latency qualification remain open. |
| IR-32 | PARTIALLY IMPLEMENTED. A cut whose previously known carry evidence has expired yields `REFERENCE_EXPIRED` and unavailable contract records. Active master and calendar reads do not expose historical effective specification revisions or calendar availability. The rate endpoint exposes availability but no approved rate-curve conversion or revision orchestration is integrated. Automatic integration remains open. |
| IR-33 | PARTIALLY IMPLEMENTED AT BASELINE. Retained candle corrections are routed and recomputed selectively. Normalized tick, OI and volume snapshots lack authoritative logical revision/retraction identifiers. Reference-driven recomputation remains open. |
| IR-34 | CONFIRMED MISSING REQUIREMENT. Contract outputs include automatic bounded midpoint-IV comparison over a transaction-owned live history. Quote dedup, exact cohort/policy isolation, and rejection of out-of-order cuts are implemented. Backdated quote correction authority remains unavailable. |
| IR-35 | PARTIALLY IMPLEMENTED. V11 combines existing ATM slices at one exact cut, with one eligible head per expiry and matching model evidence. Runtime cross-expiry scheduling and correction propagation remain open. |
| IR-36 | REQUIRES UPSTREAM EVIDENCE FOR AUTOMATIC DAILY USE. MBDC's live aggregator excludes ONE_DAY and the schedule read lacks revision availability. The current live path uses attested intraday sessions; daily predecessor automation remains open. |
| IR-37 | PARTIALLY IMPLEMENTED. Worker rejects duplicate membership and mismatched or future-known context. Isolated retained-prefix proof applies only to the configured cohort. Full attestation failure and membership-change matrix remains open. |
| IR-38 | PARTIALLY IMPLEMENTED. Isolated Kafka exercised same-cut supersession, duplicate request, abort after chain and contract forwards, read-committed invisibility and recovery, plus existing rebalance fixtures. Abrupt process termination and interrupted projection/restore remain separate runtime checks. |

Publication construction now prepares the bounded byte set before any Kafka forward. V10–V11 are additive and V1–V9 are unchanged. [Temporal and lifecycle contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#contract-lifecycle-and-as-of-reads)

The baseline build passed 163 of 176 tests with 13 skips. The final combined isolated Kafka, load and PostgreSQL build passed 167 of 178 tests with 11 skips. Both builds had zero failures and errors. The three independent numerical oracles matched their saved outputs. The final two-shard smoke submitted 1,000.4 synthetic input records/s and completed 807.9 shard dispositions/s, equivalent to about 404.0 inputs/s for this fixture, with 2.96 s p99 and backlog remaining. That fixture excludes contract and chain analytics throughput qualification.

## Prompt 10 distributed execution

Starting revision `9bd981bc909c0d1195f3fd3e2353437b0e432d5c`. Batch 4 remains **PARTIALLY IMPLEMENTED**. Isolated Kafka verified contract-local records derived from the committed chain cut, and disposable PostgreSQL verified V9 read views. No production authority change.

The baseline build discovered 176 tests, passed 164 and skipped 12. The optimized combined Kafka and PostgreSQL build passed 165 of 176, with 11 skips. Both had zero failures and errors. All three Decimal oracle outputs matched the prior results byte-for-byte. The matched burst reached 391.5 completed input equivalents/s, up from 331.6/s, and p99 declined from 4.40 to 3.27 seconds. Backlog persisted and the offered L2 run failed qualification. [Methods and measurements](../architecture/PERFORMANCE_ARCHITECTURE.md#prompt-10-qualification-evidence)

| Requirement | Disposition |
| --- | --- |
| A1 reference and session invalidation | OPEN. Shadow reference generation and schedules remain manifest-owned. Effective availability of upstream revisions needs an explicit ingestion path. |
| A2 correction handling | PARTIALLY IMPLEMENTED. The supported candle-correction path retains existing coverage. Other invalidation paths remain open and depend on verified revision evidence. |
| A3 contract output | INTEGRATION VERIFIED. Private schema 2 `v2-contract` emits independently consumable legs without another valuation. |
| A4 automatic IV history | OPEN. The existing comparison kernel remains caller-owned. |
| A5 cross-expiry coherence | OPEN. The existing surface kernel does not establish distributed cross-expiry cuts. |
| A6 latest and eligible revisions | INTEGRATION VERIFIED for V9 reads. Newer unavailable and ambiguous heads withhold the eligible result. General invalidation emission and policy precedence remain open. |
| A7 source and context proof | Existing retained-prefix Kafka guarantee verified again for the synthetic cohort. Shared recovery and wider coverage remain open. |
| A8 calendar predecessor supply | OPEN. Intraday correction windows still use explicit session evidence. Daily scheduling needs verified predecessor and calendar coverage. |

## QFAE technical identity migration

Prompt 9.1 starts from `b181864bb00b11c7a9dd80f20a0fdd944bc67ac3`. It migrates the Java source and test packages, application entry point, Maven and Spring identities, deployment, service-owned configuration and observability, Kafka groups and shadow namespaces, and Redis key prefixes. Domain payload schemas, MBDC topic names, mathematical kernels and V1–V8 migration files retain their contracts. Batch 4 implementation and acceptance status are unchanged by this work.

External deployment migration remains pending. Serving requires audited offsets, an exclusive writer and the existing database continuity checks. Shadow bootstrap requires a fresh isolated epoch and pinned topics. The owner controls repository hosting and production activation. [Deployment runbook](../09-operations/CONFIGURATION_REFERENCE.md#service-identity-and-compatibility)

Verification on Java 21 used `mvn -o clean verify` with isolated Kafka followed by `mvn -o verify` with isolated Kafka, the broker load fixture and PostgreSQL V7/V8 projection enabled. The combined run found 176 tests, passed 165, skipped 11 and recorded zero failures or errors. The three Decimal oracles matched the Prompt 9 reference outputs. Docker Compose resolved service `qfae` and image `qfae:latest`. The built image reported liveness `UP` with networking disconnected. Working source, archived documents and application JAR entries passed the obsolete-identity scan. This is isolated verification rather than a production deployment or performance acceptance result.

## Prompt 9 causal Batch 4 work

Starting QFAE revision `ff19818e0ab6a22d4883cb80839fd6d19b09987b`; frozen MBDC `b71d687e99ec9f610468795cbdced3d20a46358e`. Baseline offline Maven with isolated Kafka and legacy fan-out load discovered 172 tests, passed 160 and skipped 12. The baseline fixture submitted 999.5 ticks/s and completed 486.2 shard dispositions/s with two-shard fan-out and 6.73 s p99 visibility.

Batch 4 is **PARTIALLY IMPLEMENTED**. Final combined Maven verification ran the isolated Kafka cases, the two-shard load test and V7/V8 on PostgreSQL. It discovered 176 tests, passed 165 and skipped 11, with zero failures and errors. All three Python oracle outputs match the starting revision. Batch 5 and production authority cutover have not started.

| Finding | Implementation and supported boundary |
| --- | --- |
| IR-15 | CONFIRMED AND FIXED for the retained broker prefix. `BrokerCutAttestor` observes sequential read-committed source, journal, context and shard fences after the declared knowledge cut. It tests visible records beyond the group position, with a bounded shard tail scan for the applied data prefix. `ShadowKafkaRuntimeTest` reached eligible output on real isolated Kafka. Complete venue or provider emission is outside this guarantee. |
| IR-16 | PARTIALLY FIXED. Manifest quote-driven optional chain refreshes write bounded task-owned dirty slots and retain a later due slot until it is dispatched or coalesced. Configured finalized and corrected intraday candles enqueue affected windows from state and publish separate schema 2 realized volatility revisions. `ShadowFoundationTest` covers both automatic trigger types. Automatic reference or session scheduling and broader correction invalidation remain open. |
| IR-17 | Both cut processors emit durable lifecycle records. Dispatch registers work even if all captures are absent, allowing a terminal timeout result. Rejected capacity is explicit. |
| IR-18 | Replayed captures with identical observations preserve the greatest shard position without choosing arbitrary observation conflicts. |
| IR-19 | PARTIALLY FIXED. V8 records validated same-cut supersession links. The coordinator publishes stronger same-cut repairs with their predecessor. Equal-cut forks and stale projections are rejected independently of retries by the real PostgreSQL fixture. General policy-version precedence and invalidation by a later less-complete revision remain open. |
| IR-20 | Futures use last-traded time, spot uses its admitted exchange/publication evidence, and maturity spreads additionally require aligned futures trade times. |
| IR-21 | Realized coverage reports requested and actual matched slots and counts only observed adjacent pairs. Missing windows retain unavailable estimates. |
| IR-22 | CONFIRMED AND FIXED for coordinated cuts. Canonical sorted JSON and SHA-256 separate cut request, analytical revision, policy content and topic-specific publication identity. The reusable IV history ID still uses Java representation details and has no automatic publication path. |
| IR-23 | PARTIALLY FIXED. A bounded task-local context cache avoids repeated prior-quote reads. Cut capture seeks newest valid observations. Stage timings are instrumented. Matched runs completed 243.1 and 527.1 tick equivalents/s, respectively. Backlog persisted in both the baseline rate and higher-load fixtures. [Performance](../architecture/PERFORMANCE_ARCHITECTURE.md#prompt-9-controlled-comparison) |
| IR-24 | Worker scheduling and timeouts remain outside reusable kernels. Realized calculation takes immutable observations and explicit calendar slots, cuts and annualization policy. |

[Causal contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#retained-source-prefix-contract) · [Operational controls](../09-operations/CONFIGURATION_REFERENCE.md#prompt-9-causal-control-and-live-volatility)

IR-08 and IR-10 remain open for automatic IV-history comparison and calendar-backed daily window scheduling. IR-09 and IR-11 have code-level coverage evidence, including actual matched slots. IR-12 preserves local surface availability independent of full-chain completeness. IR-13 retains configurable market IV uncertainty and mandatory tick evidence. IR-14 adds retained data-topic attestation and keeps changelog completeness and shared recovery gates open.

Remaining Batch 4 work includes automatic reference/session dependency invalidation, broader correction scheduling, separately consumable contract-local outputs, coherent cross-expiry IV analytics, consumer eligibility fixtures for all required families, and combined worker/projector capacity evidence. M28 basis change and velocity now use a retained comparable prior cut with both baseline observations attached. Original-source attestation during active reassignment and transaction abort, plus interrupted projection restart, still need isolated end-to-end verification.

| Workstream | Current status and next dependency |
| --- | --- |
| B4-A / B4-B — review and source cuts | INTEGRATION VERIFIED for the retained configured Kafka cohort. Attestation of shared recovery and pre-retention history remains outside the isolated evidence. |
| B4-C — scheduling | PARTIALLY IMPLEMENTED. Quote refresh and retained intraday candle corrections have topology regressions. Reference/session triggers and wider correction lineage remain open. |
| B4-D — futures | CODE-LEVEL VERIFIED for trade freshness, retained-cut basis change and maturity compatibility. An integrated multi-maturity consumer workload remains open. |
| B4-E — chain | INTEGRATION VERIFIED for a fenced two-option cohort. Configured-chain PCR, local IV and max pain carry scope restrictions. Cross-expiry volatility coverage remains open. |
| B4-F — liquidity | IMPLEMENTED within the grouped leg snapshot. Independent liquidity-history integration remains open. |
| B4-G / B4-H — attribution, scenarios and exposure | CODE-LEVEL VERIFIED for the bounded grouped output and independent attribution oracles. Gross exposure requires attested quantity units and effective contract multipliers. |
| B4-I — consumer contract | PARTIALLY IMPLEMENTED. Fixtures read `CHAIN_ANALYTICS` and `REALIZED_VOLATILITY`. Additional grouped families and full consumer qualification remain open. |
| B4-J — projections | INTEGRATION VERIFIED for immutable chains and equal-cut repair in PostgreSQL. Realized output uses committed Kafka as its durable store. End-to-end projection interruption remains unverified. |
| B4-K / B4-L — verification and performance | Isolated Kafka, PostgreSQL and reference oracles executed. Sustained ingress, combined publication capacity and shared-broker drills remain open. |

## Batch 4 coordinated shadow milestone

Baseline `fb947d353f87077d88e431835817810ad1b364eb` and frozen MBDC `b71d687e99ec9f610468795cbdced3d20a46358e`. Default baseline Maven verify discovered 165 tests, passed 151 and skipped 14. The original PDF was unavailable. Formula traceability uses the verified reconstruction. Batch 4 is **PARTIALLY IMPLEMENTED**. Batch 5 and production authority cutover have not started.

Final Maven verification with the isolated Kafka, load and V7 PostgreSQL opt-ins discovered 172 tests, passed 161 and skipped 11, with zero failures or errors. The new Kafka test read a committed version 2 chain from actual shard and worker topics. V7 migration and persistence were tested separately on PostgreSQL 16. The combined run used UTC for JDBC driver compatibility with the disposable database. The [performance record](../architecture/PERFORMANCE_ARCHITECTURE.md#batch-4-milestone-measurement) separates legacy-path fixture rates from new-path gates.

| Workstream | Implementation | Open acceptance |
| --- | --- | --- |
| B4-A | IR-08 through IR-14 dispositions below | Retained source and changelog proof, automated reference refresh |
| B4-B | `ShadowTopology.CutCapture` and `ChainCutCoordinator.worker` produce a manifest-cohort shadow cut with shard positions, selected market/knowledge cuts and missing membership | Causal source-prefix and context propagation barriers, idle-partition and abort proof, full-chain completeness |
| B4-C | Operator-supplied refresh fan-out and private Kafka work stage. EOS input/work/output and bounded task pools protect this path | Automatic dependency scheduling, mandatory correction invalidation, worker outage and backpressure validation |
| B4-D | Observed futures basis, relative basis, log carry, carry-based theoretical coordinate and calendar spread plus existing `ParityForwardCalculator` | Basis changes across comparable cuts, observed forward valuation when appropriate, live evidence |
| B4-E | Configured membership, per-constituent observation and IV/Greeks, observed OI PCR, spot ATM, same-session OI and volume changes with reset status, local surface | Complete chain statistics, comparable volume PCR, max pain and maturity-wide chain coordination |
| B4-F | Observed depth, spread, tick spread, midpoint, microprice, top and visible-depth imbalance using existing liquidity formulas | Richer liquidity history; exact exchange order events are unavailable |
| B4-G | M15/M16 selected-order and exact attribution from previously eligible common spot-ATM contracts with both original endpoints | Correction-driven recomputation and broader configured attribution |
| B4-H | Bounded exact ATM scenarios and unsigned OI times raw Greeks using explicit effective provider unit evidence | Runtime multiplier evidence for live cohorts and full-coverage exposure |
| B4-I | Private schema 2 grouped `CHAIN_ANALYTICS` envelope and executable serialization fixture | Public topic promotion, separate remaining output families and replay/supersession |
| B4-J | EOS Kafka publication, additive V7 immutable and latest PostgreSQL shadow tables, separate read-committed projection | Shared broker and deployed database recovery tests, consumer integration |
| B4-K | Existing and new synthetic topology, numerical oracle and isolated integration tests | Full source barrier and real correction pipeline |
| B4-L | Canonical docs and controlled benchmark evidence | New-path sustainable >1k/s workload, stage attribution and latency acceptance |

| Finding | Disposition |
| --- | --- |
| IR-08 | Confirmed and fixed at the reusable IV history interface. Samples preserve source quote and valuation identities and both market times. Cohort statistics use one earliest eligible valuation per source quote. |
| IR-09 | Confirmed and fixed. `PointInTimeVolatility.Result.coverage` reports estimator-specific counts, actual interval, annualization and Yang–Zhang prior close. |
| IR-10 | Confirmed and partly fixed. `LogReturnCalculator` supports verified session predecessors through `RealizedVolatilityService.computeForWindow`. Callers without calendar evidence see missing daily returns instead of a guessed predecessor. Automatic schedule supply remains open. |
| IR-11 | Confirmed and fixed at the quality boundary. The legacy sufficient-observations field still describes bar count. Adjacent-return sample flags report return sufficiency separately. |
| IR-12 | Confirmed and fixed at the shadow envelope boundary. A valid local ATM is independent of complete chain coverage. |
| IR-13 | Confirmed and fixed for aligned market valuations. `solveMarket` requires a valid observed tick, applies the configurable inverse half-tick radius and carries the version, radius and tick evidence. Exact numerical invocation retains its own semantics. |
| IR-14 | Confirmed and partly fixed. The cut profile requires data topic ID pins. Optional pins on expected changelogs are compared during resume, alongside retained-offset checks. Complete changelog history, hard termination and shared-broker failure proof remain open. |

[Shadow producer and consumer contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#batch-4-private-chain-shadow-envelope) · [Configuration](../09-operations/CONFIGURATION_REFERENCE.md#batch-4-shadow-chain-operations)

## Prompt 7.2 product rename

The owner approved the Quantitative Financial Analytics Engine (QFAE) product identity for Service 2. This milestone updated documentation and display metadata.

**Batch 4 had yet to start at this milestone.** Automatic reference refresh, coordinated source progress, coherent chain scheduling, shard-to-calculation integration, revision-pinned historical processing, durable topic and changelog attestation, shared-broker interruption, hard-process termination and fencing, sustained throughput and tail-latency acceptance, and authority cutover remain open. The rename provides no closure evidence for IR-08 through IR-14.

Baseline and rename builds both passed offline Maven verification with 165 discovered, 151 passed, 14 opt-in skips, and zero failures or errors. Both numerical oracle outputs were byte-identical. Diagram checks confirmed that only quoted labels changed.

## Adversarial review of Prompts 6 and 7

Review baseline `0960225b4588bcd8c41767559b281bdb48446b7b`. Local and remote `main` matched. Baseline offline Maven discovered 156 tests and passed 142, with 14 opt-in skips. The two Decimal oracles executed against the verified mathematical reconstruction. The proprietary source PDF was unavailable in the workspace.

| Finding | Severity / disposition | Implementation and regression evidence |
| --- | --- | --- |
| IR-01 / FR03 | P1, residual defect fixed | `BrentImpliedVolatilitySolver` checks the premium interval against model prices at volatility limits, retaining the local Vega estimate as a diagnostic. `EuropeanKernelTest` distinguishes the exact and tick-quantized versions of the same premium. |
| IR-02 / FR02, FR10 | P0, residual provenance defect fixed | Independent inputs retain as-of, availability, identity and method evidence. `AlignedOptionValuation.Result` preserves the actual selection cut. `PointInTimeSurfaceTest` prevents an IV result from being relabeled under earlier knowledge. |
| IR-03 / FR02, FR04 | P1, residual maturity defect fixed | `AlignedOptionValuationTest` verifies that same-date futures with missing or different exact expiry cannot serve as observed Black-76 coordinates. Legacy date/session settings remain documented assumptions outside PIT use. |
| IR-04 / FR06, FR10 | P1, residual statistical and revision defect fixed | `MbdcObservationDecoder` retains the frozen clock and grid checks. `PointInTimeVolatilityTest` covers partial-period annualization, conflicting equal-sequence lineage and a correction excluded at an earlier cut. |
| IR-05 | Verified fixed within dedup retention | `ShadowTopology` gives the journal a UUID-keyed router owner. `ShadowKafkaRuntimeTest` checks cross-partition replay and conflicting bindings. Earlier admitted observations retain their identity and audit history. |
| IR-06 | Verified fixed within quote-history retention | `ShardQuoteStore` returns duplicate, eviction and outside-history dispositions. `ShadowFoundationTest` and the isolated fan-out fixture distinguish journal durability from in-cache coverage. |
| IR-07 | P1, partially fixed | `ShadowRuntime` rejects prior output with total offset loss in both bootstrap modes. The isolated fixture covers retained-start loss and missing group positions. Same-name topic recreation and compacted state completeness still require independent deployment attestation. |
| Narrow near-ATM pricing / FR02 | P1, fixed | `BlackScholesFormula.Prepared` evaluates the small CDF interval directly. The Decimal oracle distinguishes two adjacent representable coordinates. |
| Legacy fixed-minute returns / FR06 | P1, fixed | `RealizedVolatilityService.computeHorizonLogReturn` requires full contiguous same-session minute bars. The regression inserts a missing minute and verifies availability and the exact endpoint return. |
| Relative volatility and surface quality / FR11–12 | P1, fixed for reviewed callers | Surface slices preserve IV status and refuse synthetic values through conflicting price grids. Calendar joins require compatible venue and carry references. Delta wings require a unique strike-ordered branch. Prior IV cohorts retain original calculation cuts. |

| Requirement | Verified scope | Remaining evidence or later responsibility |
| --- | --- | --- |
| FR01 and FR10 / Batch 1 | Frozen-source structural fixtures, effective binding, separated clocks, exact maturity and correction-aware caller cuts | Deployment reference evidence, full progress vectors, revision-pinned historical orchestration and changelog attestation |
| FR02–FR05 / M01–M16 and M28 | Shared European price, IV and eight derivatives, carry equivalence, parity bands, and unchanged legacy basis and carry. Verified by `EuropeanKernelTest`, `AlignedOptionValuationTest` and `PointInTimeSurfaceTest` | Legacy reference conventions and coherent scheduling remain live activation gates |
| FR06 / M17–M22 | Five statistical estimators and raw realized variance retained. Daily Decimal fixture and correction, adjacency and shortened-slot adversaries verify the assigned scope | Caller-supplied verified sessions and corporate-action-consistent series. Incremental scheduling and annualized partial-window assumptions remain outside this calculation contract |
| FR11–FR12 / M23–M25 | Prior-only exact-cohort ranks, descriptive same-horizon spreads, OTM smile, ATM and unique Delta wings, total-variance terms and finite-grid diagnostics | Coverage and input lineage from a coordinated live or historical cut. Reproducible term interpolation requires evidenced compatible carry |
| FR14 and FR16 / M26 | Caller-owned observed India VIX selection with identity and clock evidence | Live VIX evidence, official replication and SVI calibration remain gated |
| FR17 | Isolated broker checks and bounded local harnesses | SLO-sized sustained throughput, stage attribution and production failure drills |
| FR07–FR09, FR13, FR15 and FR18 | Existing features retained where present. New work remains assigned to later scope, conditional approval or another service | Premium attribution, chain coordination, downstream features and forecasting remain outside this review |

Reproduce the numerical references and opt-in tests with the [test strategy](../architecture/TESTING_STRATEGY.md). The [review measurements](../architecture/PERFORMANCE_ARCHITECTURE.md#adversarial-review-measurements) retain the disclosure of throughput, allocations, backlog and unresolved production limits.

## Prompt 7 remediation and Batch 3

Starting revision `4465b08ad2acbb792eccf568a22702b0cc76c6af`. Baseline Maven accepted 145 discovered tests with 133 passed and 12 opt-in skips. Work includes bounded point-in-time completed-bar and surface calculations, with runtime release gates remaining separate.

| Review finding | Source and scope |
| --- | --- |
| IR-01 | Brent residual acceptance now also checks local Vega and distance from the model bounds. Half-tick conditioning is separate from numerical convergence. |
| IR-02 / IR-03 | Independent volatility carries identity, observation and knowledge times, origin, method and version. Alignment compares exact expiry with effective snapshot evidence. |
| IR-04 | Frozen Java candle bucket alignment and revision chronology constrain admission. Attested session-close truncation is supported. |
| IR-05 | The existing journal repartitions by upstream Java event UUID before the router dedup window. The fingerprint includes the canonical binding. A fresh shadow epoch is required. |
| IR-06 | Quote retention distinguishes eviction, duplicate and outside-history outcomes. |
| IR-07 | Resume preflight checks retained starts and ends and refuses nonempty input partitions missing a committed position. A durable topic-ID and changelog completeness attestation remains open. |

Batch 3 calculators preserve explicit caller cuts. Full historical reprocessing and coordinated chain publication remain later batches.

| Requirement | Implementation and evidence | Remaining gate |
| --- | --- | --- |
| M04 / FR04 | `ParityForwardCalculator` extracts a matched two-sided premium band independently of IV. A numerical fixture covers it. | Live eligibility depends on coherent cuts. Existing basis, carry and calendar spread are retained. |
| M17–M22 / FR06 | `PointInTimeVolatility` uses the five calculator kernels and an intraday squared-return sum. Independent Decimal and correction fixtures verify the windows. | The caller supplies complete attested slots and retained originals/corrections. Incremental orchestration remains open. |
| M23 / FR12 | `PointInTimeIvHistory` preserves inversion status, prior cohort, flat rank, tie percentile and same-horizon spreads. | Caller-owned history is required. Exact-contract history is not a constant-maturity series. |
| M24–M25 / FR11 | `PointInTimeSurface` emits OTM slices, ATM and delta-wing interpolation, quote diagnostics and calendar checks. | Caller establishes cut coverage. Finite-grid diagnostics do not establish global no-arbitrage. SVI and extrapolation remain outside scope. |
| M26 / FR14 | Explicit official VIX identity can yield a fresh observed index value with lineage. | Live VIX evidence remains unverified. Replication is conditional and M27 forecasting belongs to Service 4. |

The isolated runtime tests cover duplicate and conflicting UUIDs across source partitions, transactional failure, restore and retained-input loss. Durable topic-ID attestation, compacted changelog completeness, direct fencing injection and shared-broker failure drills remain open.

## Batch 2 numerical implementation

Baseline S2 `757fb70a35bc8699e0a7616fbea0ea137f73db77`, frozen S1 `b71d687e99ec9f610468795cbdced3d20a46358e`. Batch 1 reference refresh, progress vectors, authoritative handoff and shared-broker acceptance remain open.

| Requirement | Current implementation and gate |
| --- | --- |
| FR02 / M01–03 | `BlackScholesFormula.Prepared` provides unrounded price, discounted bounds, coordinate intrinsic and discounted extrinsic for BSM and fixed-forward Black-76. |
| FR03 / M13 | Brent iteration uses the existing interpolation/bisection path with separate premium and vol tolerances, explicit expired/zero/asymptote/bracket statuses, and no accepted failed iterate. The bracket is a configured search domain. |
| FR05 / M05–12 | Combined valuation computes all eight raw Greeks, with named scaling. Zero vol and payoff-only states conservatively withhold the sensitivity vector. Legacy Greek DTO preserves its original five components. |
| FR01/FR10 | `AlignedOptionValuation.calculate` consumes selected canonical quote histories and explicit terms. It validates observed future maturity, quote age, skew and knowledge cuts. Runtime scheduling and external reference-data acceptance remain gated. |
| FR17 | [Numerical performance](../architecture/PERFORMANCE_ARCHITECTURE.md) uses the opt-in mixed-request harness. Distributed capacity is a separate gate. |
| Subsequent batches | Batch 3 remains outside this implementation. |

Reproduce with [the validation standard](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md#batch-2-reproduction) and [the testing strategy](../architecture/TESTING_STRATEGY.md).

## Prompt 5.1 independent review

Review started from `b0fe4af7fb2f2802111a9f9e938bab0836c8eb5b`. The remediation requires a fresh shadow epoch because the dedup window now uses S2 availability time. Prompt 6 pure numerical work and live integration have separate gates.

| Prompt 5 requirements | Review disposition | Evidence and implications |
| --- | --- | --- |
| §6–9, §13, §24, §36 — baseline, Java schema, clocks, and quality | FULLY IMPLEMENTED AND VERIFIED for admitted Java wire families. PARTIALLY IMPLEMENTED for broader coverage and independent S2 receive versus processing clocks. | `MbdcObservationDecoder` and frozen-fixture topology tests. S2 records one intake instant for receipt, processing and local knowledge. The sidecar v3 wire is on its own topic. |
| §10–12, §14, §37 — identity, references, restrictions and alignment | IMPLEMENTED BUT INSUFFICIENTLY VERIFIED for a live cohort. PARTIALLY IMPLEMENTED for automatic refresh and live integration. | Provider-qualified identity, effective/known-time windows and continuous candle admission in `ReferenceSnapshot`. `ShardHistory.alignOption` checks canonical underlying and observed future maturity. Current rollout still needs attested reference feeds and verified session cutovers. |
| §15, §25, §39 — duplicates and corrections | IMPLEMENTED BUT INSUFFICIENTLY VERIFIED for expiry and all conflict/restart combinations. | Topology fixture exercises A/B/A, same-time observations and correction precedence. Real broker restores corrected bars. Replay dedup now uses local availability time and compares upstream timestamp evidence. |
| §16–22, §27–28, §38, §40 — topology, journal, transactions, routes, restore and fencing | IMPLEMENTED BUT INSUFFICIENTLY VERIFIED for hard process kill, direct stale-owner fencing and broker interruption. | `ShadowTopology`, epoch guards and two-instance KRaft tests establish scoped transaction, reassignment and restore behavior. Shard owners now validate membership as well as partition. |
| §23 — source progress and cuts | PARTIALLY IMPLEMENTED. | Transactional stage dispositions and shard-input offsets provide lineage. Source-prefix vectors to relevant ranges, idle partition evidence and context prefix propagation remain open for integration. Full chain coordination is DEFERRED BY APPROVED SCOPE. |
| §26 — unresolved recovery | PARTIALLY IMPLEMENTED. | Quarantine retains coordinates and digest. A fresh epoch with repaired evidence can replay retained quotes. Same-epoch retries and a live reference feed are missing. |
| §29–32, §35 — resource limits, performance and observability | PARTIALLY IMPLEMENTED. | Resource caps and metrics are wired. Time-based dedup expiry does not impose a hard row cap. The hot-partition fixture falls short of sustained throughput; disk, transaction overhead, high-percentile restore, and shared deployment baselines remain open. |
| §33–34, §41 — shadow, storage, legacy regressions | FULLY IMPLEMENTED AND VERIFIED for scoped regression. | Legacy owns analytics publication; shadow uses separate application, topics and state. No database migration accompanies this work. |
| §42–52 — doc synchronization and execution | IMPLEMENTED BUT INSUFFICIENTLY VERIFIED wherever the runtime gates above remain open. | Canonical docs, runbook and source/testing links describe the actual path. |
| §53–56 — final acceptance | PARTIALLY IMPLEMENTED. | Corrected shadow foundation supports independent pricing-kernel development. Live integration still needs progress vectors, reference validation/recovery and an explicitly wired shard-to-calculation handoff. |
| §57–60 — handover | BLOCKED BY EXTERNAL DEPENDENCY while the approved destination remains public and the prior visibility question is unresolved. | Local history is preserved. GitHub main still requires confirmed visibility before publishing Batch 1 and its remediation. |

### Root causes and remediation

- **P0 — Temporal validity.** Endpoint-only checks admitted bars across gaps. The entire bucket now requires a single effective binding, one eligible session and valid expiry.
- **P0 — Missing retained history.** The bootstrap flag could leave automatic reset enabled during resumed consumption. Startup now checks committed positions against retained beginnings, keeps resumed runs on reset policy `none`, and rejects a clean-offset bootstrap if epoch outputs show prior use.
- **P0 — Route admission.** A matching physical partition was sufficient. The shard owner now also verifies logical placement, context provenance and observation eligibility.
- **P1 — Reference-repair replay.** Router dedup used source publication time as an admission cutoff. Availability-based dedup admits retained quotes while keeping freshness decisions with the eventual caller. The approved manual route still requires retained input and operator-attested mappings.
- **P1 — Valuation alignment.** Generic clock alignment could accept unrelated instruments. The option-specific boundary now verifies the canonical spot or matching maturity future. Wiring a live calculation consumer remains later work.

No Prompt 6 implementation is authorized by this review. [Runtime evidence](../architecture/TESTING_STRATEGY.md) · [Operations](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)


## Batch 1 traceability

Starting S2 revision `5e2e3c9bf37c7ff0eeb48b82bdc8e24c5d74a965`. Frozen MBDC revision `b71d687e99ec9f610468795cbdced3d20a46358e`.

| Requirement | Implementation | Evidence and next dependency |
| --- | --- | --- |
| FR01 / IC-01, IC-02, IC-04 / T02 | IMPLEMENTED for selected shadow inputs. `MbdcObservationDecoder.decode`, `ReferenceSnapshot.resolve`. | CODE-LEVEL VERIFIED with synthetic source-shape tests. Actual populated mappings, special sessions, December 2026 handling and clock eligibility require independently attested cohort records. |
| FR10 / IC-03 / T02 | IMPLEMENTED for bounded shadow state. `ShardOwner.apply`, `ShardHistory.select` and `align`. | CODE-LEVEL VERIFIED for clock alignment, duplicates and corrections. Historical full-coverage modes are later work. |
| FR10 / IC-06 / T03 | IMPLEMENTED for separate Kafka transactions, journal/rejections, epoch fencing and assigned tasks. `ShadowTopology.build`, `RoutingPlan`, `ShadowRuntime`. | INTEGRATION VERIFIED with isolated KRaft for commit visibility, source offsets, reassignment and changelog restoration. Shared deployment and remaining failure drills are open. |
| FR10 / T03/T05 | Stage-progress foundations IMPLEMENTED. `Progress` carries input position and disposition; shard prefix is local to its input partition. | CODE-LEVEL VERIFIED. Coordinated chain cuts and idle-partition evidence are pending. |
| FR17 / T08/T09 | Bounded state, fan-out, polling and storage admission IMPLEMENTED for the shadow path. | Isolated 1,000/s arrival fixture measured and drained without unexpected dispositions. Sustained capacity at that rate fell short. Restore and disk sizing remain open. [Measurements](../architecture/PERFORMANCE_ARCHITECTURE.md#batch-1-resource-envelope-and-evidence) |
| IC-05, IC-07 and remaining integrations | DEFERRED BY APPROVED SCOPE where they depend on historical workers or Service 3 v2. | Preserve external legacy contracts and pinned source availability constraints. |

### Known issues and activation gates

- The frozen broker's configured topics and payloads are source-verified. Live runtime population, shared transaction support, provisioned topics, replication/ACLs and same-epoch recovery remain activation gates.
- The local catalog is immutable and bounded to operator-attested inputs. Automated reference refresh, missing-reference replay within an epoch, post-CAS schedules and comprehensive cohort validation remain open. Risk-free rates, corporate actions and historical contract-spec availability must be established before using them in analytics.
- Quarantine keeps recoverable coordinates and a digest only. Replay requires authorized source retention and corrected reference evidence. A fully coherent chain cut cannot be derived from these stage markers.
- Batch 1 production authority cutover remains unapproved. Batch 2 uses its aligned-observation seam independently. [Runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)


| Stage | Status | Durable evidence |
| --- | --- | --- |
| 1 Project onboarding | Completed with evidence limitations | [Onboarding summary](../onboarding/06_ONBOARDING_EVIDENCE_AND_OPEN_QUESTIONS.md) |
| 2 MBDC contract audit | Completed with documented gaps | [Audit summary](../integration-audit/08_INTEGRATION_AUDIT_SUMMARY_AND_READINESS.md), [14 findings](../integration-audit/07_SERVICE_2_INTEGRATION_GAP_REGISTER.md) |
| 3 Quantitative verification | Completed for architecture-readiness with limitations | [29-page trace](../quantitative-specification/SPECIFICATION_ANALYSIS.md), [32 formula groups](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [fixtures](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) |
| 4 Architecture blueprint | Conditionally approved for Batch 1 shadow implementation | [20 ADRs](../architecture/TECHNOLOGY_DECISIONS.md), [18 requirements and seven batches](../architecture/IMPLEMENTATION_ROADMAP.md) |

Current implementation includes the legacy analytical pipeline and the opt-in Batch 1 shadow topology. Immutable historical replay remains later work. [Current architecture](../architecture/CURRENT_ARCHITECTURE.md) · [Numerical gaps](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md)

**Batch 1 is authorized in shadow mode.** The table above records the implementation and remaining gates. [Acceptance catalogue](../architecture/TESTING_STRATEGY.md)

## Review baseline verification

Offline Maven verification on an isolated source copy with Java 21 and Maven 3.9.12 completed successfully with 127 tests, zero failures, zero errors and eight skips. Live broker and opt-in PostgreSQL paths were not enabled. The initial run on the shared default log directory had one Logback rollover error in the embedded Kafka test; using a fresh `QFAE_LOG_FILE_DIRECTORY` resolved it without code changes. This is build and local-fixture evidence, not a deployed end-to-end or performance acceptance result.
