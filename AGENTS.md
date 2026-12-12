# Service 2 engineering instructions

For bounded candle recovery and daily volatility, use the [temporal evidence contract](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#candle-recovery-and-daily-session-evidence). Preserve private topic ownership and explicit unknown coverage.

Use the [certified correction contract](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#certified-analytical-correction-and-current-epoch) for predecessor-anchored withdrawals. Do not infer source retractions from quote updates or use an absent managed lease as approval.

Follow the [managed reference contract](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#managed-reference-eligibility-and-withdrawal) when changing automatic admission or current reads. Keep reference refresh and withdrawal retry outside market processing threads, and preserve historical claims independently of current leases.

For automatic managed corrections, use the [retained replay contract](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#managed-correction-replay-and-attribution-lineage). Preserve the original causal prefix and market cut, the later correction knowledge cut, and the actual predecessor identities. SQL eligibility fences and Kafka delivery have independent durability boundaries.

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2. Use the canonical QFAE identifiers and follow the deployment migration runbook for stateful resources.

Read [README](README.md), then the sequence in [AI onboarding](docs/12-ai-enablement/AI_ONBOARDING.md). Use the [execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md) to identify the authorized batch. A readiness verdict or proposed ADR does not authorize implementation.

- Service 2 owns deterministic analytics. MBDC changes require an explicit owner-approved upstream exception. Use the pinned compatibility revisions in the integration audit. Service 3 owns feature construction, labels and training datasets. Service 4 owns forecasting. Preserve established external interfaces until the relevant migration is approved.
- The [mathematical specification](docs/quantitative-specification/MATHEMATICAL_SPECIFICATION.md) and [validation standard](docs/quantitative-specification/NUMERICAL_VALIDATION_STANDARD.md) control implementation math, units, clocks, tolerances and approved assumptions. Use independent references. Preserve nulls, numerical status, availability and lineage.
- Use the [correction and expiry contract](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#candle-correction-authority-and-current-contract-eligibility) for candle sequence processing, scope isolation, ineligible states and live expiry reads. Keep ordinary quote updates separate from correction authority.
- Read actual source and callers before changing behavior. Use existing Java 21/Maven conventions, focused changes, clear ownership and bounded work. Share financial kernels across modes and keep infrastructure out of kernel calculations. Obtain approval for new infrastructure or a change to an approved architecture boundary.
- For Batch 1 shadow work, follow the [implemented contracts](docs/architecture/DATA_AND_EVENT_CONTRACTS.md#batch-1-shadow-wire-contract) and [runbook](docs/09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations). Keep shadow events isolated from legacy publications and preserve Kafka task ownership.
- Use `mvn verify` or the platform wrapper. Keep broker/live infrastructure tests disabled unless the owner authorizes and supplies an appropriate environment. Distinguish source, integration, runtime and performance evidence.
- Inspect `git status` before edits. Preserve user changes. No destructive history or working-tree operations, force-push or inclusion of credentials, licensed data or local files. Commit/push only when in scope and to an authorized destination.
- Batch workflow: read linked requirements, inspect affected source/contracts, check dependencies and acceptance criteria, implement only the approved batch, verify, then update the tracker and impacted documentation together.
- Done means the agreed entry points work, relevant verification is recorded with scope and exact evidence, documentation and contracts match observed behavior, and unverified cases remain clearly marked.
