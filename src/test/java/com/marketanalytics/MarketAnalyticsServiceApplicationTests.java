package com.marketanalytics;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

@SpringBootTest(properties = {
		"spring.flyway.enabled=false",
		"spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
		"management.endpoint.health.group.readiness.include=readinessState"
})
class MarketAnalyticsServiceApplicationTests {

	@MockBean
	NamedParameterJdbcTemplate jdbcTemplate;

	@Test
	void contextLoads() {
	}

}
