# Execution tracker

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
- Batch 2 has not started. The next usable artifact is the reviewed Batch 1 shadow baseline. Production authority cutover remains unapproved. [Runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)


| Stage | Status | Durable evidence |
| --- | --- | --- |
| 1 Project onboarding | Completed with evidence limitations | [Onboarding summary](../onboarding/06_ONBOARDING_EVIDENCE_AND_OPEN_QUESTIONS.md) |
| 2 MBDC contract audit | Completed with documented gaps | [Audit summary](../integration-audit/08_INTEGRATION_AUDIT_SUMMARY_AND_READINESS.md), [14 findings](../integration-audit/07_SERVICE_2_INTEGRATION_GAP_REGISTER.md) |
| 3 Quantitative verification | Completed for architecture-readiness with limitations | [29-page trace](../quantitative-specification/SPECIFICATION_ANALYSIS.md), [32 formula groups](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [fixtures](../quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) |
| 4 Architecture blueprint | Conditionally approved for Batch 1 shadow implementation | [20 ADRs](../architecture/TECHNOLOGY_DECISIONS.md), [18 requirements and seven batches](../architecture/IMPLEMENTATION_ROADMAP.md) |

Current implementation includes the legacy analytical pipeline and the opt-in Batch 1 shadow topology. Immutable historical replay remains later work. [Current architecture](../architecture/CURRENT_ARCHITECTURE.md) · [Numerical gaps](../quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md)

**Batch 1 is authorized in shadow mode.** The table above records the implementation and remaining gates. [Acceptance catalogue](../architecture/TESTING_STRATEGY.md)

## Review baseline verification

Offline Maven verification on an isolated source copy with Java 21 and Maven 3.9.12 completed successfully with 127 tests, zero failures, zero errors and eight skips. Live broker and opt-in PostgreSQL paths were not enabled. The initial run on the shared default log directory had one Logback rollover error in the embedded Kafka test; using a fresh `LOG_FILE_DIRECTORY` resolved it without code changes. This is build and local-fixture evidence, not a deployed end-to-end or performance acceptance result.
