package com.qfae;

import static org.assertj.core.api.Assertions.assertThat;

import com.qfae.analytics.trigger.AnalyticsTriggerProperties;
import com.qfae.ingestion.config.AnalyticsKafkaProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.ConsumerFactory;

@SpringBootTest(properties = {
		"spring.flyway.enabled=false",
		"qfae.trigger.worker-concurrency=2",
		"spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
		"management.endpoint.health.group.readiness.include=readinessState"
})
class QfaeApplicationTests {
	@Autowired
	ApplicationContext context;

	@MockBean
	NamedParameterJdbcTemplate jdbcTemplate;

	@Test
	void contextLoads() {
		assertThat(context.getEnvironment().getProperty("spring.application.name"))
				.isEqualTo("quantitative-financial-analytics-engine");
		assertThat(context.getBean(AnalyticsTriggerProperties.class).workerConcurrency()).isEqualTo(2);
		assertThat(context.getBean(AnalyticsKafkaProperties.class).consumerGroupId()).isEqualTo("qfae-v1");
		var consumerFactory = context.getBean("analyticsStringConsumerFactory", ConsumerFactory.class);
		assertThat(consumerFactory.getConfigurationProperties()).containsEntry("auto.offset.reset", "none");
	}

}
