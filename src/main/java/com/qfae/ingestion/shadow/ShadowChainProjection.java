package com.qfae.ingestion.shadow;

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
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Projects read-committed shadow output into PostgreSQL. Kafka offsets commit after the JDBC transaction. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-projection-enabled"}, havingValue = "true")
class ShadowChainProjection {
    @Bean
    KafkaMessageListenerContainer<String, String> shadowChainProjectionListener(
            @Value("${qfae.shadow.chain-projection-topic}") String topic,
            @Value("${qfae.shadow.bootstrap-servers}") String brokers, JdbcTemplate jdbc,
            PlatformTransactionManager transactionManager, ObjectMapper mapper,
            io.micrometer.core.instrument.MeterRegistry metrics) {
        if (!topic.matches("qfae-shadow[a-z0-9-]{0,35}\\.v1\\.[a-z0-9-]{1,24}\\.v2-chain")) {
            throw new IllegalArgumentException("Expected a private QFAE shadow chain topic");
        }
        var json = ShadowConfiguration.codec(mapper);
        var transaction = new TransactionTemplate(transactionManager);
        var projection = metrics.timer("qfae.shadow.chain.sql.transaction");
        return listener(topic, brokers, record -> projection.record(() ->
                transaction.executeWithoutResult(status -> materialize(jdbc, json, topic, record.key(), record.value()))));
    }

    @Bean
    KafkaMessageListenerContainer<String, String> shadowContractProjectionListener(
            @Value("${qfae.shadow.chain-projection-topic}") String chainTopic,
            @Value("${qfae.shadow.bootstrap-servers}") String brokers, JdbcTemplate jdbc,
            PlatformTransactionManager transactionManager, ObjectMapper mapper,
            io.micrometer.core.instrument.MeterRegistry metrics) {
        if (!chainTopic.matches("qfae-shadow[a-z0-9-]{0,35}\\.v1\\.[a-z0-9-]{1,24}\\.v2-chain")) {
            throw new IllegalArgumentException("Expected a private QFAE shadow chain topic");
        }
        String topic = chainTopic.substring(0, chainTopic.length() - "v2-chain".length()) + "v2-contract";
        var json = ShadowConfiguration.codec(mapper);
        var transaction = new TransactionTemplate(transactionManager);
        var projection = metrics.timer("qfae.shadow.contract.sql.transaction");
        var container = listener(topic, brokers, record -> projection.record(() -> transaction.executeWithoutResult(status ->
                materializeContract(jdbc, json, topic, record.partition(), record.offset(), record.key(), record.value()))));
        container.getContainerProperties().setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                                             java.util.Collection<org.apache.kafka.common.TopicPartition> partitions) {
                var timeout = java.time.Duration.ofSeconds(2);
                var positions = consumer.committed(java.util.Set.copyOf(partitions), timeout);
                consumer.beginningOffsets(partitions, timeout).forEach((partition, beginning) -> {
                    var position = positions.get(partition);
                    consumer.seek(partition, projectionResumeOffset(jdbc, partition.topic(), partition.partition(),
                            beginning, position == null ? null : position.offset()));
                });
            }
        });
        return container;
    }

    private static KafkaMessageListenerContainer<String, String> listener(String topic, String brokers,
                                                                          MessageListener<String, String> handler) {
        var consumer = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers, ConsumerConfig.GROUP_ID_CONFIG, topic + ".jdbc-v1",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                topic.endsWith(".v2-contract") ? "none" : "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed", ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 16),
                new StringDeserializer(), new StringDeserializer());
        var properties = new ContainerProperties(topic);
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        properties.setMessageListener(handler);
        var listener = new KafkaMessageListenerContainer<>(consumer, properties);
        // An unhandled projection error must leave the failed offset available for operator recovery.
        listener.setCommonErrorHandler(new org.springframework.kafka.listener.CommonContainerStoppingErrorHandler());
        return listener;
    }

    static long projectionResumeOffset(JdbcTemplate jdbc, String topic, int partition, long beginning, Long committed) {
        var progress = jdbc.query("""
                SELECT projected_next_offset FROM shadow_contract_projection_progress WHERE topic = ? AND partition_id = ?
                """, rows -> rows.next() ? rows.getLong(1) : null, topic, partition);
        if (progress == null && committed == null) return beginning;
        if (progress == null || committed == null || committed < beginning || committed > progress) {
            throw new IllegalStateException("Missing or divergent shadow contract projection position");
        }
        return committed;
    }

    static void materializeContract(JdbcTemplate jdbc, ObjectMapper json, String topic, int partition, long offset,
                                    String key, String payload) {
        if (payload == null || payload.length() > 32 * 1024
                || payload.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 32 * 1024) {
            throw new IllegalArgumentException("Invalid shadow contract size");
        }
        ContractCutObservation event;
        try {
            event = json.readValue(payload, ContractCutObservation.class);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Cannot read shadow contract observation", invalid);
        }
        if (event == null || event.schemaVersion() != 2 || !"CONTRACT_ANALYTICS".equals(event.eventType())
                || !"SHADOW".equals(event.authority()) || event.eventId() == null || event.revisionId() == null
                || event.chainEventId() == null || event.chainRevisionId() == null || event.contractId() == null
                || !event.contractId().toString().equals(key) || event.marketCut() == null || event.knowledgeCut() == null
                || event.knowledgeCut().isBefore(event.marketCut()) || event.calculationConfigHash() == null
                || event.inputKnownAt() != null && event.inputKnownAt().isAfter(event.knowledgeCut())
                || event.contract() != null && !event.contractId().equals(event.contract().contract())
                || event.eligibleForPointInTime() && (event.contract() == null || !"COMPLETE".equals(event.chainCompleteness()))
                || partition < 0 || offset < 0) throw new IllegalArgumentException("Unsupported shadow contract evidence");
        int inserted = jdbc.update("""
                INSERT INTO shadow_contract_observation
                    (event_id, chain_event_id, contract_id, policy_id, topic, partition_id, first_record_offset, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb)) ON CONFLICT (event_id) DO NOTHING
                """, event.eventId(), event.chainEventId(), event.contractId(), event.calculationConfigHash(),
                topic, partition, offset, payload);
        if (inserted == 0 && !Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_contract_observation WHERE event_id = ?
                 AND topic = ? AND partition_id = ? AND first_record_offset <= ? AND payload = CAST(? AS jsonb))
                """, Boolean.class, event.eventId(), topic, partition, offset, payload))) {
            throw new IllegalStateException("Conflicting immutable shadow contract event");
        }
        jdbc.update("""
                INSERT INTO shadow_contract_projection_progress (topic, partition_id, starts_at_zero, projected_next_offset)
                VALUES (?, ?, ?, ?) ON CONFLICT (topic, partition_id) DO UPDATE
                SET projected_next_offset = excluded.projected_next_offset
                WHERE shadow_contract_projection_progress.projected_next_offset < excluded.projected_next_offset
                """, topic, partition, offset == 0, Math.addExact(offset, 1));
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
        var authority = event.revisionAuthority();
        if (authority != null && (supersedes == null || !supersedes.equals(authority.predecessorEvent())
                || authority.knownAt().isAfter(event.knowledgeCut())
                || authority.action() == ChainCut.RevisionAction.WITHDRAW && event.payload() != null)) {
            throw new IllegalStateException("Invalid analytical authority");
        }
        if (supersedes != null && (supersedes.equals(event.eventId()) || !(authority == null
                ? Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_chain_observation WHERE event_id = ? AND scope = ?
                   AND payload ->> 'logicalKey' = ? AND payload ->> 'calculationConfigHash' = ?
                   AND (market_second, market_nano, knowledge_second, knowledge_nano) = (?, ?, ?, ?))
                """, Boolean.class, supersedes, scope, event.logicalKey(), event.calculationConfigHash(),
                market, marketNano, knowledge, knowledgeNano))
                : Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM shadow_chain_observation WHERE event_id = ? AND scope = ?
                   AND payload ->> 'calculationConfigHash' = ? AND payload ->> 'topologyEpoch' = ?
                   AND (market_second, market_nano) = (?, ?)
                   AND (knowledge_second, knowledge_nano) <= (?, ?))
                """, Boolean.class, supersedes, scope, event.calculationConfigHash(), event.topologyEpoch(),
                market, marketNano, authority.knownAt().getEpochSecond(), authority.knownAt().getNano()))))) {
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
