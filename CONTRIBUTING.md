# Contributing

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

Use [AGENTS.md](AGENTS.md), the [implementation roadmap](docs/architecture/IMPLEMENTATION_ROADMAP.md) and the [execution tracker](docs/11-roadmap/EXECUTION_TRACKER.md). Work on the approved batch and record reproducible acceptance evidence with any changes to the mathematical, integration or output contract. Propose architecture changes through the relevant [decision](docs/architecture/TECHNOLOGY_DECISIONS.md) and owner review.

Build on Java 21 using `mvn verify` or the wrapper. Do not turn opt-in integration tests into unintended broker or infrastructure activity. Review the staged paths and payloads before committing.
