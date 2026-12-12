package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import org.springframework.web.client.RestClient;

/** Private read-committed control listener. HTTP never runs on a Streams task. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qfae.shadow", name = {"enabled", "chain-cuts-enabled", "candle-evidence-enabled"}, havingValue = "true")
class CandleEvidenceControl {
    record Request(UUID canonicalInstrumentId, String provider, long instrumentToken, String timeFrame,
                   Instant bucketStart, Instant bucketEnd, int firstSequence, int lastSequence,
                   UUID anchorCorrectionId, Instant knownBy) {}
    record Job(String route, int partition, String fingerprint, Request request, DailyRequest daily) {
        Job(String route, int partition, String fingerprint, Request request) {
            this(route, partition, fingerprint, request, null);
        }
    }
    record DailyRequest(UUID instrument, String provider, String segment, java.time.LocalDate endDate,
                        Instant marketCut, int count, Instant knownBy) {}
    record Result(Job job, String status, JsonNode evidence, Instant acquiredAt) {}

    @Bean
    Worker candleEvidenceWorker(ShadowRuntime runtime, ObjectMapper mapper,
            @Value("${qfae.upstream.market-data-service.base-url:http://localhost:8080}") String url,
            @Value("${qfae.upstream.market-data-service.api-token:}") String token) {
        return new Worker(runtime, ShadowConfiguration.codec(mapper), url, token);
    }

    @Bean
    KafkaMessageListenerContainer<String, byte[]> candleEvidenceListener(Worker worker) {
        var config = Map.<String, Object>of("bootstrap.servers", worker.runtime.settings().bootstrapServers(),
                "group.id", worker.topic + ".worker-v1", "enable.auto.commit", false, "auto.offset.reset", "earliest",
                "isolation.level", "read_committed", "max.poll.records", 1);
        var factory = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new ByteArrayDeserializer());
        var properties = new ContainerProperties(worker.topic);
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        properties.setMessageListener((MessageListener<String, byte[]>) worker::handle);
        var listener = new KafkaMessageListenerContainer<>(factory, properties);
        listener.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        return listener;
    }

    static final class Worker implements AutoCloseable {
        private final ShadowRuntime runtime;
        private final ObjectMapper json;
        private final RestClient http;
        private final KafkaProducer<String, byte[]> producer;
        private final String topic;

        Worker(ShadowRuntime runtime, ObjectMapper json, String url, String token) {
            if (token.isBlank()) throw new IllegalArgumentException("Candle evidence requires the upstream service token");
            this.runtime = runtime;
            this.json = json;
            this.topic = ShadowTopology.CutTopics.from(runtime.settings().namespace(), runtime.plan().epoch()).candleEvidence();
            var factory = new SimpleClientHttpRequestFactory();
            factory.setConnectTimeout(1200);
            factory.setReadTimeout(2000);
            http = RestClient.builder().baseUrl(url).requestFactory(factory)
                    .defaultHeaders(headers -> headers.setBearerAuth(token.trim())).build();
            producer = new KafkaProducer<>(Map.of("bootstrap.servers", runtime.settings().bootstrapServers(),
                    "acks", "all", "enable.idempotence", true, "max.block.ms", 3000,
                    "request.timeout.ms", 2500, "delivery.timeout.ms", 4000), new StringSerializer(), new ByteArraySerializer());
        }

        void handle(ConsumerRecord<String, byte[]> record) {
            try {
                var job = record.value() == null || record.value().length > 4096 ? null : json.readValue(record.value(), Job.class);
                if (job == null || (job.request() == null) == (job.daily() == null) || !job.route().equals(record.key())
                        || job.partition() != record.partition() || job.partition() >= runtime.plan().partitions()) {
                    throw new IllegalArgumentException("Invalid private candle evidence job");
                }
                var bytes = json.writeValueAsBytes(fetch(job));
                if (bytes.length > 160 * 1024) throw new IllegalStateException("Candle evidence result exceeds contract");
                var result = new ProducerRecord<>(runtime.topics().shards(), job.partition(), job.route(), bytes);
                result.headers().add(ShadowTopology.EVIDENCE_HEADER, new byte[]{1});
                producer.send(result).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Candle evidence interrupted", interrupted);
            } catch (Exception failure) {
                throw new IllegalStateException("Cannot commit candle evidence disposition", failure);
            }
        }

        private Result fetch(Job job) throws InterruptedException {
            for (int attempt = 0; attempt < 3; attempt++) {
                if (attempt > 0) Thread.sleep(250L << (attempt - 1));
                try {
                    var response = read(job);
                    Instant acquired = Instant.now();
                    if (job.daily() != null && response != null && "UNAVAILABLE".equals(response.path("status").asText())) {
                        return new Result(job, "UNAVAILABLE", response, acquired);
                    }
                    if (response != null && "COMPLETE".equals(response.path("status").asText())) {
                        if (job.daily() != null) return new Result(job, "COMPLETE", response, acquired);
                        if (job.request().equals(json.treeToValue(response.path("request"), Request.class))) {
                            return new Result(job, "COMPLETE", response.path("revisions"), acquired);
                        }
                    }
                    return new Result(job, "UNAVAILABLE", null, acquired);
                } catch (IOException | org.springframework.web.client.RestClientException temporary) {
                    // The input offset remains replayable until Kafka acknowledges its result.
                }
            }
            return new Result(job, "RETRY_EXHAUSTED", null, Instant.now());
        }

        private JsonNode read(Job job) throws IOException {
            var daily = job.daily();
            RestClient.RequestHeadersSpec<?> request = daily != null ? http.get().uri(
                    "/api/v1/calendar/evidence/{segment}/sessions?endDate={date}&knownBy={known}&count={count}",
                    daily.segment(), daily.endDate(), daily.knownBy(), daily.count())
                    : http.post().uri("/api/v1/historical/candle-correction-evidence")
                    .contentType(MediaType.APPLICATION_JSON).body(job.request());
            return request.exchange((ignored, reply) -> {
                if (reply.getStatusCode().is4xxClientError()) return null;
                if (!reply.getStatusCode().is2xxSuccessful()) throw new IOException("MBDC evidence unavailable");
                byte[] body = reply.getBody().readNBytes(144 * 1024 + 1);
                return body.length > 144 * 1024 ? null : json.readTree(body);
            });
        }

        @Override
        public void close() {
            producer.close(java.time.Duration.ofSeconds(3));
        }
    }
}
