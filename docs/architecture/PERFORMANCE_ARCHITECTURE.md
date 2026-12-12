# Performance architecture

## Pre-10.2A qualification workload

This workload is a handoff for measurement once the [mandatory correctness gaps](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md#mandatory-remediation-and-disposition) close. The current authority stays private. The scope includes ordinary input, automatic chain scheduling, retained corrections, cross-expiry reads and projection. The F2 2,000-source burst offered **997.0 source records/s**, committed **296.2 shard dispositions/s** and measured **11.38 s p99** ingress visibility. Two routes per input make the rate roughly 148 source equivalents/s in that controlled test only. 1,880 dispositions were outside bounded quote history. The fixture did not measure full analytical completion or sustained eligible workload. See the [F2 closure](../11-roadmap/EXECUTION_TRACKER.md#f2-closure) and `ShadowLoadTest`.

MBDC's adaptive configuration covers NIFTY and BANKNIFTY, benchmark aliases including India VIX, at most three option expiries and two futures expiries per underlying, 48 options per underlying and a 150-instrument total selection ceiling. Manifest, token budget and actual available strikes can reduce that coverage. Measure observed feed distributions from an authorized sanitized trace or publish deterministic fixture frequencies until such data is available. These are test cohorts, without subscription changes.

| Workload | Inputs and inclusion | Required output and pressure measurement |
| --- | --- | --- |
| W01 current core | Two spot indices, VIX context where distinct, four futures, two option expiries per underlying, 12 eligible CE/PE pairs across those expiries per underlying. Include additional configured options up to 48 legs per underlying to cover current cap. Use scope-defined complete fixtures and measured burst/skew. | Source-to-journal and source-prefix; CE and PE contracts, chain PCR, valuations and eligible IV and Greek outputs; projection of both parent and children. |
| W02 wider scope | Three maturities where evidenced, three option expiries, two underlyings. Sweep configured 48 and synthetic 84/128 instrument reference cohorts separately. Wider strike slices are explicit synthetic manifests. | Distribution by route/expiry, subset completeness, lease renewals, calculation cost per contract and fan-out on shared inputs. |
| W03 clustered live | Controlled base mix 75% option changes, 10% underlying, 10% futures, 5% candle/context records. Follow steady load with blocks of option quote bursts and a hot underlying/futures trigger case. Quantify skew, dropped/rejected inputs, coalescing and queue depth. | Individual option refresh and affected chain recomputation, broker-to-source conversion, source-prefix proof and unaffected-scope checks. Preserve contract writes for accepted revisions. |
| W04 correction and recovery | Repeat ordinary mix with valid/stale/duplicate candle correction, managed rate correction, missing predecessor and fail-closed withdrawal, task reassignment, restart and bounded projection lag. Freeze evidence boundaries; declare correction frequency separately from quote mix. | Time to fence current eligibility; time to successor and SQL visibility; committed state and restored offsets; no incorrect reactivation or invented replacement. Include exact-cut two- and three-expiry constituent effects. |
| W05 historical/live contention | Run W01/W04 with separately budgeted bounded pinned replay or an equivalent deterministic archive reader stress driver. Actual Prompt 11 bulk processing remains deferred. | Measure live latency and lag, queue and CPU/disk isolation, backfill rate, replay revisions and a resource ceiling where live authority remains correct. |

| Counter | Definition and observation point |
| --- | --- |
| Broker messages/s | Provider frames/callbacks received, including multi-packet frames. Count control/reconnect traffic separately. |
| Normalized source records/s | Committed Kafka ingress records after decoding/normalization. Report ticks, candles, corrections and reference events separately. Primary ladder denominator. |
| Kafka internal records/s | Journal, routing/repartition, context, work and changelogs by topic and bytes. Keep retries visible. |
| Shard dispositions/s | Committed terminal route outcomes. Split accepted, evicted, stale and outside history. |
| Completed source records/s | Distinct ingress coordinates with all expected dispositions and required source-prefix progress. Report correlated mandatory analytical work separately. |
| Financial calculations/s | Counts by kernel and valuation/leg. Record IV solver evaluations/iterations, chain runs, attribution repricings, realized windows and expiry assembly separately. |
| Analytical output records/s | Read-committed chain, contract, volatility, withdrawal and lifecycle records, by family. Report eligible fraction and semantic reconciliations. |
| SQL projection rate | Immutable rows and transactions/s, committed batch sizes, current-view freshness and observed-prefix lag. |

Qualification ladder uses **1,000, 5,000, 10,000, 25,000, 50,000 and 100,000 normalized source records/s**. For the initial sustained floor, propose a five-minute warm-up and 30-minute steady window plus bounded drain and controlled recovery, repeated for W01, W03 and W04. Record versions, seed, available/eligible counts, offered and completed rates, backlog slopes, exact offsets, visibility p50/p95/p99, correction-to-fence time, elapsed drain and recovery. Qualification requires reaching the offered floor at steady-state completion, no growing backlog or unaccounted work, reproducible eligible results, bounded resource use, and documented latency/recovery budgets agreed before the formal run. Existing per-leg freshness constraints remain separate from the benchmark latency budgets. Upper tiers are comparative targets gated by cost and resource headroom. “Millions of calculations/minute” means measured kernel/valuation throughput with a stated mix and concurrency, independent of source throughput.

Observed local host inventory during the audit was 10 physical cores, 12 logical processors, 15.7 GiB RAM and 138.2 GiB free on the workspace volume. Capture actual service/container CPU and RAM allocation, JVM heap and GC, RocksDB working set/changelog retention, disk read/write and WAL throughput, database indexes/write amplification, Kafka partition balance, network bytes and serialization allocations. Compare isolated kernel, Kafka paths and full application runs on equivalent evidence. The current coordinator limits include 16 concurrent cuts per owner, 32 retained replacements and 256 KiB per frozen replay capture, so budget exhaustion and withheld replacements are workload outcomes to measure. Profile the existing deployment before any technology decision.

## Prompt 10.1-R2B smoke

Two isolated 2,000-record ingress runs each offered about 1,000 source inputs/s. They completed 465.1 and 514.6 input equivalents/s at two dispositions per input, with 2.47 and 1.80 seconds p99 and a drain after offered load stopped. The managed reference fixture separately exercises the durable scheduling, withdrawal retry and Kafka admission path at correctness-test scale. These runs do not establish sustained calculation or reference refresh capacity.

## Prompt 10.1-R2A ingress smoke

`mvn -o -Dtest=ShadowLoadTest -Dqfae.shadow.load-test=true test` ran sequentially against the starting revision and R2A checkout on the same Windows host while the MBDC regression was active. The test submitted 2,000 synthetic inputs, each routed to two shards. This fixture excludes analytical calculation and SQL projection. Both runs drained all expected dispositions. Run-to-run contention prevents attribution of the difference to the correction implementation.

| Measurement | Starting revision | R2A |
| --- | ---: | ---: |
| Submitted input/s | 994.7 | 998.8 |
| Completed input equivalents/s | 286.5 | 321.5 |
| Visibility p50 / p95 / p99 / p99.9 (ms) | 4,512 / 5,237 / 5,275 / 5,312 | 4,020 / 4,581 / 4,703 / 4,734 |
| Outstanding shard dispositions at last submission | 3,988 | 3,925 |
| Drain after last submission (ms) | 4,970 | 4,219 |
| Process CPU / GC (ms) | 38,031 / 117 | 37,610 / 126 |
| Allocated bytes | 674,602,064 | 673,167,576 |

The sustained 1,000-input/s gate remains unqualified. Targeted correction tests confirm bounded window fan-out; this run supplies no sustained correction-load measurement.

## Prompt 10 qualification evidence

The matched fixture used Java 21.0.9 on Windows (Core i7-1355U), one isolated in-process KRaft broker, two Streams threads, and one source partition carrying 2,000 synthetic spot records. Each source record fans out to two shards. Completed input equivalents are committed shard dispositions divided by two for this specific fixture. Both runs verify individual source offsets and disposition counts. A disposition includes a record explicitly outside bounded quote history. This fixture excludes chain computation, contract output and SQL projection. The pinned MBDC selection code defaults to NIFTY and BANKNIFTY, ten baseline strike wings and a 150 selected-subscription budget. Those defaults do not attest a deployed subscription universe or provider throughput.

| Metric | Rename baseline | Fan-out encoding reuse |
| --- | ---: | ---: |
| Offered ticks/s | 1,000.0 | 999.0 |
| Committed shard dispositions/s | 663.2 | 783.0 |
| Completed input equivalents/s | 331.6 | 391.5 |
| Submit-to-visible p50 / p95 (ms) | 3,347.01 / 4,324.09 | 2,614.26 / 3,213.75 |
| Submit-to-visible p99 / p99.9 / max (ms) | 4,397.55 / 4,430.02 / 4,435.17 | 3,266.53 / 3,287.25 / 3,290.53 |
| Outstanding dispositions at the last submission | 3,751 | 3,280 |
| Drain time (ms) | 4,031.18 | 3,106.60 |
| Process CPU (ms) | 37,750 | 29,765 |
| Process allocated bytes | 702,623,504 | 677,477,904 |
| Aggregate JVM GC time (ms) | 144 | 103 |

JFR `profile` recordings cover the combined isolated test runs. Of 218 baseline Streams-thread execution samples, 55 had the send frame, 49 the encoder, 25 the decoder and 23 the route frame. Of 133 optimized samples, 29 had the send frame, 36 the encoder, 20 the decoder and eight the route frame. Inclusive counts overlap. The main identifiable removable cost was encoding the same `Routed` payload once per shard. The task now encodes once and retains the original route keys, context version, processor coordinate and Kafka sends. The new `qfae.shadow.route.encode` timer reports counts and time by stage. The assertion verifies one context serialization for each unique fixture input.

JFR also sampled producer and transaction-client work. These samples do not isolate broker commit duration, RocksDB write amplification, disk, network or a dominant end-to-end cost. Retain Java 21 and Kafka Streams for this increment. Native arithmetic and alternate stream engines have no matched workload evidence here. The unchanged numerical oracles cover financial behavior; this burst does not qualify the analytical worker, SQL projection, or the sustainable 1,000-record/s target.

The 5,000/s offered-rate attempt submitted 6,000 records at 4,270.7/s, with 449.1 shard dispositions/s (224.6 input equivalents/s), 25,208.03 ms p99 and zero unexpected dispositions. All 12,000 dispositions were outstanding at the last submission. Drain took 25,317.70 ms. It verified 6,000 route encodes. The load generator itself reached less than 5,000/s and the service accumulated backlog, so L2 failed qualification. Higher tiers and multi-instance scaling were not tested.

The PostgreSQL 16 disposable loopback fixture measured 1,200 single-row projection transactions on one JDBC connection after 64 warm-up writes. It confirmed 118.6 commits/s with p50/p95/p99/p99.9/max of 6.959/16.667/21.655/27.817/29.752 ms. WAL insert position advanced 1,848,472 bytes during the measurement. It verifies immutable row count and latest projection and excludes Kafka consumption, connection-pool concurrency and backpressure. Enable `qfae.chain.projection-benchmark-count=1200` when running `ShadowChainProjectionPostgresTest` against the approved disposable loopback test database.

The longer L1 trial submitted 12,000 records at 999.0/s. It completed 382.3 shard dispositions/s (191.2 input equivalents/s) with 50,368.44 ms p99 and no unexpected dispositions. At the last submission 22,360 dispositions were outstanding. The 50,770.75 ms drain confirms that the matched short-burst improvement falls short of the sustained target. No sustainable end-to-end capacity has been qualified.

Reproduce the matched fixture with `mvn -o -Dqfae.shadow.kafka-test=true -Dqfae.shadow.load-test=true "-DargLine=-XX:StartFlightRecording=filename=qfae-profile.jfr,settings=profile,dumponexit=true" verify`. Use `jfr print --json --stack-depth 45 --events jdk.ExecutionSample,jdk.ObjectAllocationSample qfae-profile.jfr` and filter Streams-thread samples. Optional load parameters are `qfae.shadow.load-rate` and `qfae.shadow.load-count`. Keep JFR files outside publication.

## Prompt 9 controlled comparison

The isolated KRaft fixture used Java 21.0.9 on Windows with 2,000 synthetic ticks, one source partition and fan-out to two shards. It verifies committed counts and measures visibility from submit to the last shard disposition. It does not exercise analytical workers or SQL projections under load.

| Metric | Starting revision | Prompt 9 run |
| --- | ---: | ---: |
| Submitted source ticks/s | 999.5 | 999.9 |
| Committed shard dispositions/s | 486.2 | 1,054.1 |
| Completed tick equivalents/s | 243.1 | 527.1 |
| p50 / p95 visibility (ms) | 6,094.13 / 6,619.22 | 1,717.34 / 1,921.73 |
| p99 / p99.9 visibility (ms) | 6,731.93 / 6,754.82 | 1,972.29 / 1,994.78 |
| Maximum visibility (ms) | 6,759.40 | 2,000.66 |
| Process CPU (ms) | 34,234 | 22,828 |
| Dispositions outside bounded quote history | 1,088 | 806 |

A preceding post-change run reported 497.2 shard dispositions/s and 5,945.65 ms p99. The range of observed results precludes attributing the full change to a single optimization. The instrumented run found one cold context read (0.05 ms) and 2,000 source decodes (205.56 µs mean). There were 996 committed shard dispositions at the last submission, leaving 3,004 outstanding. Drain took 1,794.48 ms. Process allocation was 702,885,520 bytes and GC was 72 ms during the measurement. Process counters include the private broker and test client. The baseline was uninstrumented for these counters.

Task-local context reuse removes a repeated persistent previous-quote read from the hot path. Reverse quote selection avoids deserializing older rows after finding the newest eligible cut input. Worker and projection timers support separate stage measurement. These runs establish neither a dominant CPU bottleneck nor a language or native-code limitation. Sustained throughput, stage-level CPU attribution, analytical publication and SQL-projection throughput remain open.

A higher-load run used 6,000 ticks at 1,498.0 submitted/s, with 1,110.8 committed shard dispositions/s (555.4 completed tick equivalents/s) and no unexpected dispositions. Visibility p50/p95/p99/p99.9 was 5,751.62/6,927.93/7,018.71/7,080.92 ms, with a 7,081.01 ms maximum. There were 1,187 dispositions by the last submission, leaving 10,813 outstanding. Drain took 6,797.92 ms. The run recorded 58,781 process CPU ms, 1,890,653,592 allocated bytes, 230 ms of GC and 5,880 dispositions outside bounded quote history. This larger burst also fell below sustained arrival capacity.

The final combined verification repeated the 2,000-tick fixture at 995.5 submitted ticks/s, 912.4 committed shard dispositions/s and 2,507.69 ms p99 visibility. The run recorded 878 dispositions at the last submission and 2,374.84 ms of drain time. The sustained 1,000 source records/s gate remains unmet.

## Batch 4 milestone measurement

The legacy isolated two-shard fan-out workload submitted 2,000 synthetic ticks at 1,000.4/s. All 4,000 shard dispositions committed at 796.3/s, equivalent to 398.2 completed input ticks/s with fan-out two. Visibility p50/p95/p99/p99.9 was 2.77/3.03/3.11/3.13 seconds. The run used 26.25 process CPU seconds and counted 1,202 dispositions outside the bounded quote history. Backlog developed. The fixture measures ingestion and routing and does not exercise the new cut worker or V7 projection under load. New-path allocation, throughput, queue behavior under load, stage bottlenecks and production capacity remain unmeasured.

## Adversarial review measurements

The combined opt-in Maven run used Java 21.0.9 HotSpot on Windows and an Intel i7-1355U. It used the existing warmups and workloads described below. Prepared price, combined price and Greeks, and IV had 9.76M, 2.90M, and 620k operations/s respectively. Single-IV group p50/p99 was 204/371 µs over 128 inversions. Thread allocation was 0.02, 248.02 and 344.06 bytes/op respectively. The previous release reported 640k IV/s and 304.06 bytes/op. These single-run figures do not establish a throughput trend.

| Workload | Operations/s | p50 / p95 / p99 / p99.9 (µs) | Bytes/op |
| --- | ---: | ---: | ---: |
| 60-bar completed window | 5,526 | 162 / 321 / 809 / 2,558 | 20,536 |
| 10-strike surface | 14,572 | 45 / 66 / 217 / 754 | 16,182 |
| 100-strike surface | 2,394 | 390 / 742 / 1,548 / 9,000 | 158,368 |

The 60-bar and 100-strike fixtures measured lower throughput and more allocation than the Prompt 7 figures below. The new checks retain additional revision and solver lineage. Isolated reruns varied, so the measurements do not identify the cause or magnitude of a sustained service regression.

The final isolated Kafka fixture submitted 2,000 ticks at 999.6/s. It committed all 4,000 shard dispositions at 759.4/s, including 1,742 outside bounded quote history. Visibility p50/p95/p99 was 2.96/3.37/3.42 s. A preceding successful fixture at 993.5 submitted ticks/s measured 114.6 dispositions/s and 33.11 s p99. Each tick fans out to two shards, and completed observation throughput is half the disposition rate. Neither run sustained the arrival rate. Stage-level CPU attribution, production throughput, broker interruption, and the full latency targets remain unverified.

## Prompt 7 bounded calculation harness

Run `mvn -o -Dtest=PointInTimeVolatilityTest,PointInTimeSurfaceTest -Dqfae.batch3.benchmark=true test`. The harness warms each of three workloads for 1,500 calls, samples 2,000 calls on one HotSpot thread and measures thread allocation. The realized test includes slot indexing and revision selection for 60 completed bars. The surface tests construct and diagnose slices at 10 and 100 strikes from precomputed quote valuations. They exclude IV inversion and downstream scheduling.

The shadow load counts every committed shard disposition. Source-UUID repartitioning can send an older quote behind newer updates for the same instrument. The test now quantifies quotes outside the retained window separately. Sustained arrival and tail-latency service gates remain open.

Final Windows Java 21.0.9 fixture on the i7-1355U host:

| Workload | Operations/s | p50 / p95 / p99 / p99.9 (µs) | Bytes/operation |
| --- | ---: | --- | ---: |
| 60-bar completed window | 9,668 | 103 / 145 / 367 / 1,368 | 19,960 |
| 10-strike surface | 11,858 | 73 / 139 / 415 / 868 | 15,868 |
| 100-strike surface | 2,656 | 270 / 618 / 1,287 / 9,526 | 150,687 |

The final isolated shadow run submitted 995 observations/s and committed all 4,000 shard dispositions for 2,000 journal records. It drained at 391 shard dispositions/s, with 1,810 outside the bounded quote history and p99 visibility of 8.72 s. The prior Batch 2 fixture measured 372 shard dispositions/s and 8.78 s p99 before separate reporting of outside-history observations. These short runs establish correctness for the observed dispositions and give no sustained capacity or stable performance improvement claim. Correction-specific cost, per-stage bottleneck attribution, GC, heap and disk profiles remain unmeasured.

## Batch 2 local numerical benchmark

Run `mvn -o -Dtest=EuropeanKernelLoadTest -Dqfae.batch2.benchmark=true test`. Java 21.0.9 HotSpot on Windows, Intel i7-1355U, one measured thread, default Surefire JVM settings. The mixed set contains 512 prepared call/put BSM and Black-76 inputs, varied strikes and vols, and ordinary and intraday maturities. Each workload uses 600 warm-up groups and 600 timed groups. Allocation is measured with the JVM thread counter. Timings cover groups and include nested model work. The three-IV workload counts one group of three inversions as one operation.

| Workload | Ops/s | Group size | Group p50/p99 microseconds | Allocated bytes/op |
| --- | ---: | ---: | ---: | ---: |
| Prepared price | 3,387,326 | 512 | 127.60 / 472.90 | 0.02 |
| Price and eight Greeks | 2,338,029 | 512 | 214.30 / 354.40 | 248.02 |
| Single IV inversion | 640,318 | 128 | 167.30 / 401.30 | 304.06 |
| Three IV trials | 182,527 | 128 | 604.60 / 1891.60 | 912.06 |

IV iterations p50/p95/max were 6/14/18. Thread CPU times were 78.1, 125.0, 93.8 and 359.4 ms in table order. These are isolated workload measurements from the final run, with a pooled pricing distribution and a mixed JIT warm-up profile. A before/after comparison, JMH forks, GC, heap and single-request p99 remain unmeasured. These rates exclude live shard state, quote selection and transport. Service capacity and the 1–60 million/minute scenarios retain independent acceptance gates.

## Prompt 5.1 load evidence

Each isolated run sent 2,000 synthetic spot inputs through one hot source partition with two shard targets, two Streams threads and a single local Kafka 3.7.1 broker. Counts from the read-committed verifier were 2,000 journal records and 4,000 shard updates per run with zero unexpected dispositions. Rates for completed observations divide the drain-inclusive shard rate by two.

| Requested ingress/s | Actual submitted/s | Shard updates/s | Fully fanned-out observations/s | p50 / p95 / p99 / p99.9 / max visibility (s) | JVM CPU seconds including broker |
| ---: | ---: | ---: | ---: | --- | ---: |
| 1,000 | 1,000 | 647 | 323 | 4.02 / 4.11 / 4.15 / 4.19 / 4.19 | 36.9 |
| 5,000 | 4,715 | 563 | 281 | 5.91 / 6.56 / 6.72 / 6.72 / 6.72 | 38.3 |
| 10,000 | 9,510 | 271 | 136 | 10.34 / 14.34 / 14.54 / 14.54 / 14.54 | 80.7 |
| 25,000 | 11,292 | 244 | 122 | 13.86 / 16.07 / 16.21 / 16.21 / 16.21 | 91.8 |

End-to-end latency runs from producer submission to committed shard progress on both partitions and includes queueing, Kafka transactions and the verifier's poll. These are short bursts, with sources averaging 841 bytes and journal records averaging 1,613 bytes. The run did not achieve the requested 25,000/s submission rate. All runs built backlog and failed the sustained-arrival gate. Live deployment sizing, consumer lag time series, transaction-only overhead, memory, disk and restore-time distributions remain unmeasured. Each run also verified that an expired committed source position causes a failed restart with the offset intact.

The final combined regression repeated the 1,000/s case at 999.7 submissions/s and 351.7 shard updates/s, or about 176 fully fanned-out observations/s. Its p99 was 9.38 s. The difference between the two short runs is evidence of variability in the local fixture.

## Batch 1 resource envelope and evidence

**IMPLEMENTED.** Default one thread (maximum eight), 250 records per poll, 50 ms Kafka commit interval, 32 quotes per shard-local instrument (maximum 64), one-hour source-ID retention (configurable), and seven-day candle-version state eligibility. Manifest limits are 8 MiB, 10,000 bindings, 1,024 sessions, 2,048 placements, 64 context targets per underlying and 20,000 conservatively counted shard-state keys. Upstream declarations are 16/8/8/8/4 partitions for ticks/1m/5m/15m/corrections. Deployments must verify actual values.

**ESTIMATE.** Compute the provisioned data-topic cap as the sum of `retention.bytes × replica count` across all topic partitions. Runtime startup defaults to a 4 GiB cap for the five shadow data topics. Kafka segment overshoot, internal changelogs, S1 areas and local RocksDB have separate budgets. Journal growth begins at ingress rate × serialized journal bytes × retention seconds. Context growth also multiplies by actual configured fan-out. A proposed 48-hour window is workload-dependent. Observe the disk and retention horizon against worst lag ahead of activation.

**MEASURED, isolated fixture.** On Windows and Java 21.0.9 with an Intel i7-1355U (10 cores, 12 logical processors, 15.7 GiB RAM), the opt-in runtime used one embedded Kafka 3.7.1 broker at RF1 and two Streams threads to handle 2,000 synthetic spot observations on one hot input partition with fan-out to two shard partitions. Submission was 999 events/s. All 2,000 journal and 4,000 shard-progress records arrived with zero unexpected dispositions. The drain-inclusive shard-progress rate was 357/s, equivalent to about 178 fully fanned-out observations/s. The mean wire sizes were 841 bytes for the source and 1,613 for the journal. Submission to read-committed visibility on both shards measured p50 8.61 s, p95 9.06 s, p99 9.22 s, p99.9 9.23 s and max 9.24 s. Aggregate JVM CPU time including broker was 69.8 s. The workload drained with backlog and fell short of sustained processing at the arrival rate.

The first trial exposed full-quote-history serialization on every update. The revised owner writes one bounded per-observation row and evicts the oldest row when necessary. The measurements above use the revised storage layout. Test warm-up and broker/processor resource sharing limit cross-run comparisons. [Load test](../../src/test/java/com/qfae/ingestion/shadow/ShadowLoadTest.java)

**NOT VERIFIED.** Sustained capacity, larger bursts, pure processor latency, heap/off-heap/disk growth, broker transaction overhead, changelog amplification, restore distributions and shared broker overhead remain open. Run the benchmark independently before choosing buffer, retention or scale settings. No financial kernel runs in this workload.

All capacity numbers in this document are planning estimates and acceptance targets. No workload benchmark was executed during Prompt 4. Existing reported tests/live traces are insufficient for a throughput SLA. [Prior evidence](../archive/SERVICE-2-IMPLEMENTATION-STATUS.md) · [HLD profiles](HIGH_LEVEL_DESIGN.md#deployment-evolution)

## Workload equations

Count ingress broker events `E`, state accepts `U`, evaluated contracts `V`, solver calls `I`, Greek vectors `G`, output events `O`, persisted rows `P`. Count each vector and solver as one operation and count solver internal evaluations separately. Model across multiple hot underlyings. Illustrative assumptions:

- 90% of ingress events update state, 40% are option changes and 50% of those admit local pricing work. Add 2,000/s bounded context-triggered evaluations across active underlyings. `U=.9E; V=.2E+2000; I=.5V; G=V; O=.1V; P=.5O`. Distinct instruments depend on subscription sets and repeated updates; report separately. Bid/ask/mid all-side publication can multiply solver work by three for that cohort.
- CPU service demand assumptions, per event/result: 8µs ingest/routing/state, 3µs shared model pricing, 24µs per IV solve (includes iterative evaluation), 2µs Greek vector incremental, 10µs output encode and admission. `CPU=(8E+3V+24I+2G+10O)/1e6/.65` cores at 65% planned utilization. This simplified compute envelope excludes broker/storage/GC/coordination and surfaces; use those as separately allocated server resources. If measured processing cost triples, compute-core estimate triples. Add profiler measurements for JIT, cache eviction, lock waits and alloc/GC.
- Example record sizes before compression: S1 source 600 B, S2 observation 450 B, combined routed/changelog 300 B per E (optimistic average to validate), compact output 1,200 B. Byte/s baseline `600E+450E+300E+1200O`; this sums one stream copy per path. Add read consumers, replication, context/control fan-out, checkpoint traffic, index/headers and lag replay. Storage uses S2 writes only, `(.75E+1.2O)×22,500/10^6` decimal GB at nominal 375-minute accounting session and RF1 pre-compression. Calendar actual minutes can exceed this example. With RF3 and compression ratio .5, multiply by 1.5 for replicas before headers/indexes. No own new table takes that volume automatically.

| E/s | V/s | I/s | G/s | V+I+G | O/s | Illustrative cores | Path MB/s | S2 log gross GB/session |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 2,200 | 1,100 | 2,200 | 5,500 | 220 | 0.07 | 1.61 | 22.8 |
| 5,000 | 3,000 | 1,500 | 3,000 | 7,500 | 300 | 0.14 | 7.11 | 92.5 |
| 10,000 | 4,000 | 2,000 | 4,000 | 10,000 | 400 | 0.23 | 13.98 | 179.6 |
| 25,000 | 7,000 | 3,500 | 7,000 | 17,500 | 700 | 0.50 | 34.59 | 440.8 |
| 50,000 | 12,000 | 6,000 | 12,000 | 30,000 | 1,200 | 0.95 | 68.94 | 876.1 |
| 100,000 | 22,000 | 11,000 | 22,000 | 55,000 | 2,200 | 1.84 | 137.64 | 1746.9 |

At 5k ingress, `4500` accepted state updates and `150` query rows/sec at the chosen sampling policy. At 400 B/row, 150×22,500×400=1.35 GB/session of payload before row/index/WAL overhead. Using 1.5–3× for hot storage yields ~2–4 GB/session; measure WAL and compression separately. For 750 sessions, a 150-row/s historical analytical cohort is ~2.53B rows. At 80–200 compressed B/row, ~203–506 GB and ~1,510–3,770 files of 128 MiB if well packed, before metadata and small-file loss. This intentionally high all-session example motivates explicit cohorts/timeframes/output policies. Halving sampling frequency roughly halves projected storage. Count by expiry/asset scope and data completeness. Redis cache estimate 5k instruments × 4 families × 2 KiB ≈39 MiB payload plus overhead/replication; cap initially ~128 MiB in A, benchmark key/value actuals.

### Compute-only pressure bands

Compare a hypothetical mix of 1 price + 1 vector + 1 IV per group (29µs) and the separate worst case all-IV (24µs each). Do not infer ingress capacity from this table. Effective compute cores at 65%, excluding infrastructure.

| Calculations/min | Per sec | Cores, mixed | Cores, IV-only |
| ---: | ---: | ---: | ---: |
| 1,000,000 | 16,667 | .25 | .62 |
| 5,000,000 | 83,333 | 1.24 | 3.08 |
| 10,000,000 | 166,667 | 2.48 | 6.15 |
| 30,000,000 | 500,000 | 7.44 | 18.46 |
| 60,000,000 | 1,000,000 | 14.87 | 36.92 |

1k and 5k ingress are initial pilot/load gates, not measured subscription rates. Verify live recordings and peak cohorts first. 10k and 25k are burst/regression scenarios; 50k/100k are stretch and accelerated replay research, not initial production promises. Preserve prior 16.7k/50k event/s targets as future acceptance scenarios separate from analytical operations. The older reported partial runs do not establish these loads on the frozen commit.

## Fan-out, partitions and recovery

Let two active underlyings each have N contracts distributed across expiries and the same effective spot update rate f. Naive pricing and Greek vectors each cost `2Nf`; IV also costs this much under a full inverse-reprice policy. At 29µs per triple, 100k triples/s cost ~4.46 planned compute cores and 1M costs ~44.6, before ingress, transfer, state and output. If every option result emits 1,200 B, they respectively require 120 MB/s and 1.2 GB/s of uncompressed publication alone.

| N per underlying | f=10 Hz V,G,I each | f=100 Hz each | f=500 Hz each |
| ---: | ---: | ---: | ---: |
| 100 | 2,000 | 20,000 | 100,000 |
| 500 | 10,000 | 100,000 | 500,000 |
| 1,000 | 20,000 | 200,000 | 1,000,000 |

At N=500/f=100, 100k contracts × 256 B touched per evaluation is 25.6 MB/s optimistic payload traffic (layout, cache misses and copies increase practical memory traffic). Packing many expiries on one underlying owner overloads one task. A two-tier plan dedicates selected chains to 4–16 shards (measure), broadcasts only eligible reference/context deltas per distinct affected shard, and caps each shard's latest budget. Example: 2 × 8 shards × 100 context/s = 1,600 context deliveries/s; at 240 B ≈384 kB/s before replication. Coalesce derived latest slots, initially 100ms for approved cohorts, with independent option-quote triggers and no coalescing of admitted journal facts. 2×500 at 10 eligible slots/sec yields 10k context evaluations/s if all admitted; a global cap of 2k in the planning model therefore requires a rotating priority budget and explicit incomplete/latest coverage. Never publish those rates as full universe coverage. Calculate surface batches independently, serialize commit and result ownership, and promote approximate Taylor paths only after measured error/band and later exact check.

Partition sizing `P ≥ ceil(r × hotSkew / testedPartitionServiceRate)` plus independent broker bytes/sec and requested worker concurrency. Example at 25k ingress, worst hot partition twice average and 4k/s measured capacity assumption ⇒ ≥13 partitions; 16 initial executes median case but must be tested. At 100k ⇒ ≥50 and candidate 64, plus explicit epoch and partition map migration. Measure actual skew by input/topic and stage, max shard service rates, hot expiry+strike distribution and chained context pressure. Because first-stage input partitions are frozen, S2 cannot scale that stage beyond available upstream source partitions by adding downstream partitions.

Memory envelope illustration: 5k live contracts ×64 updates ×256 B ≈82 MB raw snapshots; state index, context, candles, queues, local store caches and heap overhead can multiply this. Budget 2–4 GiB S2 JVM/container in A including off-heap and buffers, and warm state disk separately. Tune after histograms. With replay generation rate λ and catch-up µ, restore-to-current estimate = state bytes/restore throughput + lag records/(µ−λ). Example 1 GB at 100 MB/s ≈10s plus 60k/(8k−5k)=20s, ignoring rebalance/IO/commit detection; if µ≤λ drain never finishes. Disk log plus state-store restore traffic is part of acceptance, and cold prefix loss causes explicit unavailable state. Configure capture retention longer than measured outage/catch-up budget or hold release.

## Latency objectives and measurement design

Targets below apply to Profile B, 16 physical cores/64 GiB/NVMe, 6 live cores, in-region/LAN same-host broker first benchmark, 5k ingress/s, declared mix above, warmed JVM, Kafka end-to-end separate from isolated compute. Measure p50/p95/p99/p99.9/max and backlog for each class, with event-validity and load bucket tags.

| Class / timing boundary | Planning p50 / p95 / p99 / p99.9 | Max/queue policy |
| --- | --- | --- |
| Quote-derived in-memory calculation after alignment | .02/.10/.25/1 ms | Record actual max; actor queue p99 ≤10ms under accepted load |
| BSM/Black-76 kernel | 3/10/25/100 µs | Record tails by input regime and execution mode |
| Complete Greek vector after aligned input | 5/15/40/150 µs | Shared intermediates validated independently |
| IV solve per valid side | 25/100/250/1000 µs | Report iterations, no guessed result on cap/stop, prevalence by regime |
| Cross-instrument snapshot select/validate | .05/.25/1/3 ms | Excludes waiting for new inputs, deadline/missing metrics separate |
| Option-chain cut request to eligible merged result | 50/150/300/750 ms | Absolute 1s cutoff initial; report partial and missing generations |
| Surface job admission through result | 150/500/1000/3000 ms for ≤200 valid IV points | Measured queue+compute; cap jobs/iterations by policy, emit failure |
| S2 source-consumed observation through analytical Kafka commit | 35/85/150/300 ms for eligible contract-local outputs | Record actual max and availability; encompasses stage transactions; report per-stage queue. Initial p99 lag age ≤250ms steady, <5s after planned burst, verify. |
| Committed S2 result through S3 broker consumption/availability | 20/75/200/500 ms pilot objective, independent S3 deployment gate | Measure consumer lag, S3 durable write and serving separately |
| Historical chunk | Measure p50/p95/p99/p99.9/max start through sealed part; p95 planning ≤60s at ≤50k eligible rows on 4 cores | Document skew, overlap and object-store time. Throughput min acceptance based on agreed cohort/time budget. |

Broker→S1 receipt and S1 publish/append→S2 poll measured independently with clock uncertainty and instrument provenance. No S2 control over exchange or network. S2 queue wait, align, serialized state/compute latency, commit, then S3 sink times are recorded separately. Use meaningful load windows and sampling, separate error/timeout populations and record max including rebalance. Do not add individual p99s and claim pipeline p99. Sub-ms pure/in-memory work is a test objective independent of transport/durability. Tune Streams commit p99 vs durable recovery and staged latency, never disable durability invisibly.

## Resource control and experiments

Paused/backpressured source partitions keep polling via framework. Bound queues, task-local dirty state, context fan-out and engine CPU per role. When behind, preserve source observations and required correction work, shed optional refits/refresh latest cadence before dropping outputs. Mark latency/service degradation and exact affected windows. Pool quotas, DB connection limits, object bandwidth, historical concurrency and disk reserve isolate workloads. Shut down cleanly with bounded drain/fencing; a transaction abort rolls work into durable retry. Virtual threads may assist blocking REST/object calls only with semaphores and measured carrier behavior.

JMH kernel cases BSM, Black-76, all Greeks, IV, skew/surface, batch/scenario, with result consumption, representative chain, expiry/volatility tails, valid and nonconvergent cases, multiple forks/warm-ups/alloc stats. JFR for heap, GC, off-heap, lock and flame graphs. Integration workload uses deterministic source fixtures and recorded anonymized/synthetic mix with agreed ground truth. Test 30-minute sustained, 60-second burst, 6-hour soak and simultaneous historical. Baseline vs optimized Java, then optional SIMD/Rust across same tolerances, topology, role limits and hardware as in [ADR 19](TECHNOLOGY_DECISIONS.md). Production-scale claims require real brokers/sinks and repeatable tails, historical measurements and failure gates.
