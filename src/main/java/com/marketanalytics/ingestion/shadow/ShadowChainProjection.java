package com.marketanalytics.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Projects read-committed shadow output into PostgreSQL. Kafka offsets commit after the JDBC transaction. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "analytics.shadow", name = {"enabled", "chain-projection-enabled"}, havingValue = "true")
class ShadowChainProjection {
    @Bean
    KafkaMessageListenerContainer<String, String> shadowChainProjectionListener(
            @Value("${analytics.shadow.chain-projection-topic}") String topic,
            @Value("${analytics.shadow.bootstrap-servers}") String brokers, JdbcTemplate jdbc,
            PlatformTransactionManager transactionManager, ObjectMapper mapper,
            io.micrometer.core.instrument.MeterRegistry metrics) {
        if (!topic.matches("s2-shadow[a-z0-9-]{0,35}\\.v1\\.[a-z0-9-]{1,24}\\.v2-chain")) {
            throw new IllegalArgumentException("Expected a private QFAE shadow chain topic");
        }
        var json = ShadowConfiguration.codec(mapper);
        var transaction = new TransactionTemplate(transactionManager);
        var consumer = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers, ConsumerConfig.GROUP_ID_CONFIG, topic + ".jdbc-v1",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed", ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 16),
                new StringDeserializer(), new StringDeserializer());
        var properties = new ContainerProperties(topic);
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        var projection = metrics.timer("analytics.shadow.chain.sql.transaction");
        properties.setMessageListener((MessageListener<String, String>) record -> projection.record(() ->
                transaction.executeWithoutResult(status -> materialize(jdbc, json, topic, record.key(), record.value()))));
        var listener = new KafkaMessageListenerContainer<>(consumer, properties);
        // An unhandled projection error must leave the failed offset available for operator recovery.
        listener.setCommonErrorHandler(new org.springframework.kafka.listener.CommonContainerStoppingErrorHandler());
        return listener;
    }

    static void materialize(JdbcTemplate jdbc, ObjectMapper json, String topic, String key, String payload) {
        if (payload == null || payload.length() > 512 * 1024) throw new IllegalArgumentException("Invalid v2 chain size");
        ChainCutAnalytics.Envelope event;
        try {
            event = json.readValue(payload, ChainCutAnalytics.Envelope.class);
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read v2 chain projection", e);
        }
        if (event.schemaVersion() != 2 || !"CHAIN_ANALYTICS".equals(event.eventType()) || !"SHADOW".equals(event.authority())
                || event.eventId() == null || event.revisionId() == null
                || event.eligibleForPointInTime() && (!"COMPLETE".equals(event.completeness()) || event.payload() == null
                        || event.payload().causalPrefix() == null || !event.payload().coverage().sourcePrefixVerified())
                || event.payload() != null && !key.equals(event.payload().underlying() + "/" + event.payload().exchange()
                    + "/" + event.payload().segment() + "/" + event.payload().expiry())) {
            throw new IllegalArgumentException("Unsupported chain projection envelope");
        }
        long market = event.cutoffAt().getEpochSecond();
        int marketNano = event.cutoffAt().getNano();
        long knowledge = event.knowledgeCut().getEpochSecond();
        int knowledgeNano = event.knowledgeCut().getNano();
        String scope = topic + "|" + key;
        var supersedes = event.supersedesEventId();
        if (supersedes != null && (supersedes.equals(event.eventId()) || !Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_chain_observation WHERE event_id = ? AND scope = ?
                   AND payload ->> 'logicalKey' = ? AND payload ->> 'calculationConfigHash' = ?
                   AND (market_second, market_nano, knowledge_second, knowledge_nano) = (?, ?, ?, ?))
                """, Boolean.class, supersedes, scope, event.logicalKey(), event.calculationConfigHash(),
                market, marketNano, knowledge, knowledgeNano)))) {
            throw new IllegalStateException("Invalid chain supersession lineage");
        }
        int inserted = jdbc.update("""
                INSERT INTO shadow_chain_observation
                    (event_id, scope, market_second, market_nano, knowledge_second, knowledge_nano, payload, supersedes_event_id)
                VALUES (?, ?, ?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS uuid))
                ON CONFLICT (event_id) DO NOTHING
                """, event.eventId(), scope, market, marketNano, knowledge, knowledgeNano, payload, supersedes);
        if (inserted == 0 && !Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_chain_observation
                    WHERE event_id = ? AND scope = ?
                      AND (payload - 'calculatedAt') #- '{payload,observedShardPositions}' #- '{payload,causalPrefix}'
                          = (CAST(? AS jsonb) - 'calculatedAt') #- '{payload,observedShardPositions}' #- '{payload,causalPrefix}')
                """, Boolean.class, event.eventId(), scope, payload))) {
            throw new IllegalStateException("Conflicting immutable chain revision");
        }
        if (event.payload() == null && supersedes == null) return;
        jdbc.update("""
                INSERT INTO shadow_chain_latest (scope, event_id, market_second, market_nano, knowledge_second, knowledge_nano)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (scope) DO UPDATE SET event_id = excluded.event_id,
                    market_second = excluded.market_second, market_nano = excluded.market_nano,
                    knowledge_second = excluded.knowledge_second, knowledge_nano = excluded.knowledge_nano
                WHERE (excluded.market_second, excluded.market_nano, excluded.knowledge_second, excluded.knowledge_nano)
                    > (shadow_chain_latest.market_second, shadow_chain_latest.market_nano,
                       shadow_chain_latest.knowledge_second, shadow_chain_latest.knowledge_nano)
                   OR shadow_chain_latest.event_id = CAST(? AS uuid)
                """, scope, event.eventId(), market, marketNano, knowledge, knowledgeNano, supersedes);
    }
}
