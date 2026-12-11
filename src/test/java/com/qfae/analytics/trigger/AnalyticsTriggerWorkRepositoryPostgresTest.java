package com.qfae.analytics.trigger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "isolated.trigger.repository.test", matches = "true")
class AnalyticsTriggerWorkRepositoryPostgresTest {

    private AnalyticsTriggerWorkRepository repository;

    @BeforeEach
    void setUp() throws Exception {
        String jdbcUrl = requiredProperty("isolated.trigger.repository.jdbc-url");
        if (!jdbcUrl.matches("jdbc:postgresql://(127\\.0\\.0\\.1|localhost):[0-9]+/analytics_trigger_test")) {
            throw new IllegalStateException("Trigger repository tests require the isolated loopback analytics_trigger_test database");
        }
        String user = requiredProperty("isolated.trigger.repository.username");
        String password = requiredProperty("isolated.trigger.repository.password");
        String schema = "trigger_test_" + UUID.randomUUID().toString().replace("-", "");
        new org.springframework.jdbc.core.JdbcTemplate(new DriverManagerDataSource(jdbcUrl, user, password))
                .execute("CREATE SCHEMA " + schema);
        DriverManagerDataSource dataSource = new DriverManagerDataSource(jdbcUrl + "?currentSchema=" + schema, user, password);
        NamedParameterJdbcTemplate jdbcTemplate = new NamedParameterJdbcTemplate(dataSource);
        jdbcTemplate.getJdbcTemplate().execute(Files.readString(
                Path.of("src/main/resources/db/migration/V4__analytics_trigger_work.sql")
        ));
        jdbcTemplate.getJdbcTemplate().execute(Files.readString(
                Path.of("src/main/resources/db/migration/V2__analytics_outbox.sql")
        ));
        jdbcTemplate.getJdbcTemplate().execute(Files.readString(
                Path.of("src/main/resources/db/migration/V5__numeric_trace_propagation.sql")
        ));
        jdbcTemplate.getJdbcTemplate().execute(Files.readString(
                Path.of("src/main/resources/db/migration/V6__durable_w3c_trace_context.sql")
        ));
        repository = new AnalyticsTriggerWorkRepository(jdbcTemplate);
    }

    @Test
    void newerTicksReplacePendingWorkAndCompletionIsConditionalOnSourceEvent() {
        UUID masterVersion = UUID.randomUUID();
        UUID firstEvent = UUID.randomUUID();
        UUID newerEvent = UUID.randomUUID();
        Instant firstTime = Instant.now();
        enqueue(masterVersion, firstEvent, firstTime);

        AnalyticsTriggerWorkRepository.WorkItem stale = repository.findAvailable(10).getFirst();
        repository.enqueue(7001, masterVersion, "NIFTY|2026-12-31|22000|CE|NFO", "NIFTY",
                UUID.randomUUID(), firstTime.minusSeconds(1), AnalyticsTriggerCoordinator.TriggerReason.OPTION_TICK);
        repository.enqueue(7001, masterVersion, "NIFTY|2026-12-31|22000|CE|NFO", "NIFTY",
                newerEvent, firstTime.plusSeconds(1), AnalyticsTriggerCoordinator.TriggerReason.OPTION_TICK);

        AnalyticsTriggerWorkRepository.WorkItem current = repository.findAvailable(10).getFirst();
        assertEquals(newerEvent, current.sourceEventId());
        assertFalse(repository.markCompletedIfCurrent(stale));
        assertTrue(repository.markCompletedIfCurrent(current));
        assertTrue(repository.findAvailable(10).isEmpty());
    }

    @Test
    void deferredWorkSurvivesAndAnewTickMakesItAvailableAgain() {
        UUID masterVersion = UUID.randomUUID();
        UUID firstEvent = UUID.randomUUID();
        Instant firstTime = Instant.now();
        enqueue(masterVersion, firstEvent, firstTime);
        AnalyticsTriggerWorkRepository.WorkItem item = repository.findAvailable(10).getFirst();

        assertTrue(repository.deferIfCurrent(item, Duration.ofMinutes(2), "quote dependency is stale"));
        assertTrue(repository.findAvailable(10).isEmpty());

        UUID retryEvent = UUID.randomUUID();
        repository.enqueue(7001, masterVersion, "NIFTY|2026-12-31|22000|CE|NFO", "NIFTY",
                retryEvent, firstTime.plusSeconds(2), AnalyticsTriggerCoordinator.TriggerReason.OPTION_TICK);
        AnalyticsTriggerWorkRepository.WorkItem retried = repository.findAvailable(10).getFirst();
        assertEquals(retryEvent, retried.sourceEventId());
        assertEquals(0, retried.retryAttempt());
        assertTrue(repository.markObsoleteIfCurrent(retried, "master identity changed"));
        assertTrue(repository.findAvailable(10).isEmpty());
    }

    private void enqueue(UUID masterVersion, UUID eventId, Instant marketTimestamp) {
        repository.enqueue(
                7001,
                masterVersion,
                "NIFTY|2026-12-31|22000|CE|NFO",
                "NIFTY",
                eventId,
                marketTimestamp,
                AnalyticsTriggerCoordinator.TriggerReason.OPTION_TICK
        );
    }

    private String requiredProperty(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing isolated trigger repository property: " + name);
        }
        return value;
    }
}
