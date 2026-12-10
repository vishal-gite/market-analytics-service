# Existing configuration and verification

Use Java 21, Maven, the existing Kafka/Redis endpoints and a PostgreSQL analytics database with TimescaleDB. [Application properties](../../src/main/resources/application.yaml) and [Compose](../../docker-compose.yml) are source of truth for current defaults. Configure datasource, Kafka bootstrap servers, Redis host/port and S1 base URL using environment variables. Keep database, Redis and bearer credentials external. Compose attaches to the existing MBDC network. A healthy Actuator endpoint and loaded master do not prove eligible synchronized options data.

Routine offline verification uses `mvn -o verify`. The live candle integration test requires `SERVICE1_LIVE_BASE_URL` and `SERVICE1_LIVE_API_TOKEN`; leave both unset for offline review. Disposable PostgreSQL repository tests require their explicit JVM opt-ins and may only run against their designated test database. Tests using embedded Kafka are local fixtures, not verified deployment behavior. [Target testing and runbook](../architecture/TESTING_STRATEGY.md)

Compose uses `ANALYTICS_LOG_DIR` as an optional host log mount and defaults to `./logs/s2`. For Maven tests, set the separate `LOG_FILE_DIRECTORY` process environment variable to an isolated empty directory. This avoids sharing a rollover directory with an existing runtime.
