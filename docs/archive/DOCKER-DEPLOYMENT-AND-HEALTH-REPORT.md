# Docker Deployment and Health Report — 2026-11-13

> Historical evidence. For current behavior and the proposed design, see the [documentation index](../README.md).

## Deployment

| Container | Image | Final state |
|---|---|---|
| S1 `market-data-service-app-1` | `market-data-service:latest`, image `sha256:5d6a7d1c529e4e29ff235e8092d4a68d4ee2efeb05104086bfcb8b0ccc1b57c2` | Running; authenticated Kite WebSocket connected |
| S2 `market-analytics-service-market-analytics-1` | `market-analytics-service:latest`, image `sha256:f4bce4c7d1b8162923a0a255e789b25e1e0f6efd388825ce40e069f4d518edb3` | Running and healthy |
| S3 `feature-engineering-feature-engineering-1` | `feature-engineering:live-validation`, image `sha256:b84ef6ba8df386b52079d7a5dbe019ef88363f618950941a53ac0d5cc9457d14` | Running and healthy; `/ready` HTTP 200 |
| Kafka | `apache/kafka:3.9.0` | Running and healthy |
| PostgreSQL/TimescaleDB | `timescale/timescaledb-ha:pg16` | Running and healthy |
| Redis | `redis:7-alpine` | Running and healthy |

The user had already updated/restarted Docker Desktop. No additional Docker Desktop restart was performed. For the Snappy fix, only S3 was rebuilt and force-recreated with `--no-deps`; S1, S2, and dependencies remained running. Kafka consumer group offsets and all persistent data were preserved.

## Resource and cleanup snapshot

- Docker Engine reported version 29.9.3 after the user's restart. C: had 248.3 GB free.
- Host RAM: 15.7 GB total, 0.9 GB available.
- Docker stats: S3 98.50% CPU and 247 MiB / 1 GiB; S2 79.41% CPU and 535 MiB; S1 25.24% CPU and 865 MiB; PostgreSQL 130.94% CPU and 1.04 GiB; Kafka 18.40% CPU and 1.34 GiB; Redis 9.70% CPU and 154 MiB.
- After the targeted `docker builder prune --all --force`, build cache was 0 B (previously 31.93 GB, 20.58 GB reclaimable). No volumes or images were pruned. Final Docker accounting: images 30.72 GB, containers 2.877 GB, volumes 13.66 GB.
- Seven non-running containers remained because their purpose/dependencies were not established; none were blindly removed. No PostgreSQL, Redis, or Kafka volume was deleted.

**Operational verdict:** all required application and dependency containers were simultaneously running, and S3 readiness succeeded. Production acceptance is still blocked by S3 analytics lag/freshness and the host's low available RAM/high CPU load.
