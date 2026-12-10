package com.qfae.ingestion.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Configures resilient Kafka consumers with MANUAL_IMMEDIATE acknowledgment,
 * per-token partition ordering preservation, and bounded retry backoff.
 */
@Configuration
@EnableKafka
public class AnalyticsKafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsKafkaConsumerConfig.class);

    private final AnalyticsKafkaProperties kafkaProperties;

    public AnalyticsKafkaConsumerConfig(AnalyticsKafkaProperties kafkaProperties) {
        this.kafkaProperties = kafkaProperties != null
                ? kafkaProperties
                : AnalyticsKafkaProperties.defaultProperties();
    }

    @Bean
    public ConsumerFactory<String, String> analyticsStringConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers
    ) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, kafkaProperties.consumerGroupId());
        // A new deployment group must have audited positions before this factory can consume.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, kafkaProperties.maxPollRecords());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ProducerFactory<String, String> ingestionDlqProducerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers
    ) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean(name = "ingestionDlqKafkaTemplate")
    public KafkaTemplate<String, String> ingestionDlqKafkaTemplate(
            ProducerFactory<String, String> ingestionDlqProducerFactory
    ) {
        return new KafkaTemplate<>(ingestionDlqProducerFactory);
    }

    @Bean
    public ProducerFactory<String, Object> analyticsProducerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers
    ) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean(name = "kafkaTemplate")
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> analyticsProducerFactory) {
        return new KafkaTemplate<>(analyticsProducerFactory);
    }

    @Bean
    public CommonErrorHandler ingestionKafkaErrorHandler(
            KafkaTemplate<String, String> ingestionDlqKafkaTemplate,
            @Value("${qfae.kafka.dlq-send-timeout-ms:5000}") long dlqSendTimeoutMs
    ) {
        FixedBackOff backOff = new FixedBackOff(
                kafkaProperties.retryBackoffIntervalMs(),
                kafkaProperties.maxRetryAttempts()
        );

        return new DefaultErrorHandler((record, exception) -> {
            String key = record.key() != null ? record.key().toString() : "UNKNOWN";
            String payload = record.value() != null ? record.value().toString() : "";
            log.error("Exhausted {} retry attempts for Kafka record [topic={}, partition={}, offset={}, key={}]. Routing to DLQ [{}].",
                    kafkaProperties.maxRetryAttempts(),
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    key,
                    kafkaProperties.invalidEventsDlqTopic(),
                    exception);
            try {
                sendToDlq(ingestionDlqKafkaTemplate, kafkaProperties.invalidEventsDlqTopic(),
                        key, payload, dlqSendTimeoutMs);
            } catch (RuntimeException dlqEx) {
                log.error("CRITICAL: Failed publishing exhausted record to DLQ topic [{}]",
                        kafkaProperties.invalidEventsDlqTopic(), dlqEx);
                throw dlqEx;
            }
        }, backOff);
    }

    static void sendToDlq(
            KafkaTemplate<String, String> kafkaTemplate,
            String topic,
            String key,
            String payload,
            long timeoutMs
    ) {
        try {
            kafkaTemplate.send(topic, key, payload).get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while confirming Kafka DLQ publication", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Kafka DLQ publication was not confirmed before timeout", e);
        }
    }

    @Bean(name = "tickKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> tickKafkaListenerContainerFactory(
            ConsumerFactory<String, String> analyticsStringConsumerFactory,
            CommonErrorHandler ingestionKafkaErrorHandler
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(analyticsStringConsumerFactory);
        factory.setAutoStartup(false);
        factory.setConcurrency(kafkaProperties.tickConsumerConcurrency());
        factory.setCommonErrorHandler(ingestionKafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean(name = "candleKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> candleKafkaListenerContainerFactory(
            ConsumerFactory<String, String> analyticsStringConsumerFactory,
            CommonErrorHandler ingestionKafkaErrorHandler
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(analyticsStringConsumerFactory);
        factory.setAutoStartup(false);
        factory.setConcurrency(kafkaProperties.candleConsumerConcurrency());
        factory.setCommonErrorHandler(ingestionKafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean(name = "systemKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> systemKafkaListenerContainerFactory(
            ConsumerFactory<String, String> analyticsStringConsumerFactory,
            CommonErrorHandler ingestionKafkaErrorHandler
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(analyticsStringConsumerFactory);
        factory.setAutoStartup(false);
        factory.setConcurrency(1);
        factory.setCommonErrorHandler(ingestionKafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
