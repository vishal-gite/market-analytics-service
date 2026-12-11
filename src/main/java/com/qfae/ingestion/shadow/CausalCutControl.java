package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;

/** Broker attestation executes on its own bounded control listener, outside Streams owner threads. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-cuts-enabled", "chain-causal-enabled"},
        havingValue = "true")
class CausalCutControl {
    @Bean
    Admission causalCutAdmission(ShadowRuntime runtime, ObjectMapper mapper, MeterRegistry metrics,
                                 ObjectProvider<ShadowReferenceRefresh> referenceRefresh) {
        return new Admission(runtime, ShadowConfiguration.codec(mapper), metrics, referenceRefresh.getIfAvailable());
    }

    @Bean
    KafkaMessageListenerContainer<String, byte[]> causalCutListener(Admission admission) {
        var config = Map.<String, Object>of("bootstrap.servers", admission.runtime.settings().bootstrapServers(),
                "group.id", admission.topics.admissions() + ".attestor-v1", "enable.auto.commit", false,
                "auto.offset.reset", "earliest", "isolation.level", "read_committed", "max.poll.records", 1);
        var factory = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new ByteArrayDeserializer());
        var properties = new ContainerProperties(admission.topics.admissions());
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        properties.setMessageListener((MessageListener<String, byte[]>) admission::handle);
        var listener = new KafkaMessageListenerContainer<>(factory, properties);
        listener.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        return listener;
    }

    static final class Admission implements AutoCloseable {
        private final ShadowRuntime runtime;
        private final ShadowTopology.CutTopics topics;
        private final ObjectMapper json;
        private final MeterRegistry metrics;
        private final Admin admin;
        private final KafkaConsumer<byte[], byte[]> reader;
        private final KafkaProducer<String, byte[]> producer;
        private final BrokerCutAttestor attestor;
        private final ShadowReferenceRefresh referenceRefresh;
        private final Clock clock = Clock.systemUTC();

        Admission(ShadowRuntime runtime, ObjectMapper json, MeterRegistry metrics) {
            this(runtime, json, metrics, null);
        }

        Admission(ShadowRuntime runtime, ObjectMapper json, MeterRegistry metrics, ShadowReferenceRefresh referenceRefresh) {
            this.runtime = runtime;
            this.json = json;
            this.metrics = metrics;
            this.referenceRefresh = referenceRefresh;
            var settings = runtime.settings();
            String epoch = runtime.plan().epoch();
            topics = ShadowTopology.CutTopics.from(settings.namespace(), epoch);
            String brokers = settings.bootstrapServers();
            admin = Admin.create(Map.of("bootstrap.servers", brokers,
                    "request.timeout.ms", 2000, "default.api.timeout.ms", 2000));
            reader = new KafkaConsumer<>(Map.of("bootstrap.servers", brokers, "isolation.level", "read_committed",
                    "enable.auto.commit", false, "auto.offset.reset", "none", "max.poll.records", 64,
                    "fetch.max.bytes", 262144, "max.partition.fetch.bytes", 131072),
                    new ByteArrayDeserializer(), new ByteArrayDeserializer());
            producer = new KafkaProducer<>(Map.of("bootstrap.servers", brokers, "acks", "all", "enable.idempotence", true,
                    "max.block.ms", 5000, "request.timeout.ms", 3000, "delivery.timeout.ms", 5000),
                    new StringSerializer(), new ByteArraySerializer());
            attestor = new BrokerCutAttestor(settings.namespace() + "-v1-" + epoch, runtime.topicIds(), clock);
        }

        void handle(ConsumerRecord<String, byte[]> record) {
            try {
                ChainCut cut;
                try {
                    cut = record.value() != null && record.value().length <= 4096
                            ? json.readValue(record.value(), ChainCut.class) : null;
                } catch (java.io.IOException | IllegalArgumentException malformed) {
                    cut = null;
                }
                if (cut == null || cut.prefix() != null || cut.revisionAuthority() != null || !cut.scope().equals(record.key())
                        || !cut.epoch().equals(runtime.plan().epoch())) {
                    send(topics.requests(), record.key(), new byte[0]);
                    return;
                }
                if (referenceRefresh != null) {
                    var bound = referenceRefresh.bind(cut);
                    if (bound == null) {
                        var id = cut.id().toString();
                        var position = new ShadowTopology.Coordinate(record.topic(), record.partition(), record.offset());
                        send(topics.lifecycle(), id, json.writeValueAsBytes(new ShadowTopology.CutLifecycle(
                                id, "reference", "UNAVAILABLE", "REFERENCE_EVIDENCE_UNAVAILABLE", position)));
                        return;
                    }
                    cut = bound;
                }
                CausalPrefix proof;
                try {
                    proof = attestor.attest(admin, reader, cut, runtime.settings().sourceTopics(), runtime.topics());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Cut attestation interrupted", interrupted);
                } catch (Exception unavailable) {
                    var id = cut.id().toString();
                    var position = new ShadowTopology.Coordinate(record.topic(), record.partition(), record.offset());
                    send(topics.lifecycle(), id, json.writeValueAsBytes(new ShadowTopology.CutLifecycle(
                            id, "attestation", "UNAVAILABLE", "PREFIX_EVIDENCE_UNAVAILABLE", position)));
                    send(topics.requests(), cut.scope(), json.writeValueAsBytes(cut));
                    metrics.counter("qfae.shadow.cut.attestation", "result", "unavailable").increment();
                    return;
                }
                send(topics.certified(), cut.scope(), json.writeValueAsBytes(cut.withPrefix(proof)));
                metrics.counter("qfae.shadow.cut.attestation", "result", "certified").increment();
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new IllegalStateException("Cannot publish cut admission disposition", failure);
            }
        }

        private void send(String topic, String key, byte[] bytes) throws Exception {
            producer.send(new ProducerRecord<>(topic, key, bytes)).get(6, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(3));
            reader.close(Duration.ofSeconds(3));
            admin.close(Duration.ofSeconds(3));
        }
    }
}
