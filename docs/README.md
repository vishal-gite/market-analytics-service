# Documentation index

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

Batch 2's entry points are the [mathematical conventions](quantitative-specification/MATHEMATICAL_SPECIFICATION.md#batch-2-executable-conventions), [verification](quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md#batch-2-reproduction), and [implementation status](11-roadmap/EXECUTION_TRACKER.md#batch-2-numerical-implementation).

Batch 1 adds an [opt-in implemented shadow pipeline](architecture/CURRENT_ARCHITECTURE.md#current-opt-in-batch-1-shadow-path). Its [contracts](architecture/DATA_AND_EVENT_CONTRACTS.md#batch-1-shadow-wire-contract), [runbook](09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations) and [verification](architecture/TESTING_STRATEGY.md#batch-1-verification) are the entry points for review.

The repository uses domain collections while retaining stable links to the four completed review stages. Source and reported test results describe the current baseline. The architecture and roadmap describe a proposed future implementation.

| Domain | Canonical entry points |
| --- | --- |
| Overview | [Project context](onboarding/01_PROJECT_UNDERSTANDING.md), [boundaries](onboarding/02_PLATFORM_ARCHITECTURE_AND_SERVICE_BOUNDARIES.md), [implementation status](onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md) |
| Requirements and mathematics | [Functional requirements](quantitative-specification/FUNCTIONAL_REQUIREMENTS.md), [page traceability and Indian market conventions](quantitative-specification/SPECIFICATION_ANALYSIS.md), [formulas](quantitative-specification/MATHEMATICAL_SPECIFICATION.md), [input requirements](quantitative-specification/INPUT_DATA_REQUIREMENTS.md), [implementation gaps](quantitative-specification/IMPLEMENTATION_GAP_ANALYSIS.md), [validation and executable fixtures](quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) |
| Architecture and processing | [Current code architecture](architecture/CURRENT_ARCHITECTURE.md), [proposed HLD](architecture/HIGH_LEVEL_DESIGN.md), [proposed LLD](architecture/LOW_LEVEL_DESIGN.md), [technology and decisions](architecture/TECHNOLOGY_DECISIONS.md) |
| Data, Kafka and storage | [MBDC contract audit](integration-audit/08_INTEGRATION_AUDIT_SUMMARY_AND_READINESS.md), [frozen wire contracts](integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md), [historical contracts](integration-audit/04_HISTORICAL_DATA_INTEGRATION.md), [proposed messaging, storage and Service 3 v2 contract](architecture/DATA_AND_EVENT_CONTRACTS.md) |
| Performance and testing | [Workload, scalability and benchmark plan](architecture/PERFORMANCE_ARCHITECTURE.md), [testing and recovery](architecture/TESTING_STRATEGY.md) |
| Operations | [Configuration and verification](09-operations/CONFIGURATION_REFERENCE.md), [current observability](../OBSERVABILITY-AND-DISTRIBUTED-TRACING.md), [log retention](../LOG-FILE-STORAGE-AND-RETENTION.md), [target operational procedures](architecture/TESTING_STRATEGY.md#operator-procedures) |
| Roadmap and handover | [Implementation roadmap and risk register](architecture/IMPLEMENTATION_ROADMAP.md), [execution tracker and open gates](11-roadmap/EXECUTION_TRACKER.md), [integration issues](integration-audit/07_SERVICE_2_INTEGRATION_GAP_REGISTER.md) |
| Agent enablement | [Repository instructions](../AGENTS.md), [AI onboarding](12-ai-enablement/AI_ONBOARDING.md), [source navigation](12-ai-enablement/CODEBASE_NAVIGATION.md) |
| Historical evidence | [Archive index](archive/README.md), [original specification provenance](quantitative-specification/SOURCE_REFERENCE.md) |

## Evidence vocabulary

**CURRENTLY IMPLEMENTED** is visible in active source. **CODE-LEVEL VERIFIED** means a specific source path or independent numerical check was inspected or executed, with scope recorded. **INTEGRATION VERIFIED** requires the actual interfaces under a stated fixture and version. **RUNTIME VERIFIED** requires an observed deployed workload. Historical reports retain the revisions and limitations associated with their runs. **PROPOSED ARCHITECTURE** is the design for review. **APPROVED BUT NOT IMPLEMENTED** requires explicit owner approval. **CONDITIONAL DECISION** requires its named gate. **DEFERRED** is outside current committed scope. **BLOCKED** names missing evidence, data or authorization. These labels are not interchangeable.
