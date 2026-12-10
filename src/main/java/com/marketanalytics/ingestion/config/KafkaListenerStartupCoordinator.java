package com.marketanalytics.ingestion.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.KafkaException;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class KafkaListenerStartupCoordinator implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(KafkaListenerStartupCoordinator.class);

    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final String bootstrapServers;
    private final AtomicBoolean unavailableReported = new AtomicBoolean();
    private volatile boolean brokerAvailable;
    private volatile java.time.Instant lastSuccessfulProbe;

    public KafkaListenerStartupCoordinator(
            KafkaListenerEndpointRegistry listenerRegistry,
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers
    ) {
        this.listenerRegistry = listenerRegistry;
        this.bootstrapServers = bootstrapServers;
    }

    @Scheduled(fixedDelayString = "${analytics.kafka.consumer.startup-retry-ms:5000}")
    public void startListenersWhenKafkaIsAvailable() {
        var containers = listenerRegistry.getListenerContainers();

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
        )) {
            admin.describeCluster().nodes().get(3, TimeUnit.SECONDS);
            brokerAvailable = true;
            lastSuccessfulProbe = java.time.Instant.now();
            unavailableReported.set(false);
            if (containers.isEmpty()
                    || containers.stream().anyMatch(container -> !container.isRunning())) {
                listenerRegistry.start();
                log.info("Started analytics Kafka listeners after broker became available");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            brokerAvailable = false;
            reportUnavailable(e);
        } catch (ExecutionException | TimeoutException | KafkaException e) {
            brokerAvailable = false;
            reportUnavailable(e);
        }
    }

    @Override
    public Health health() {
        var containers = listenerRegistry.getListenerContainers();
        boolean listenersRunning = !containers.isEmpty()
                && containers.stream().allMatch(MessageListenerContainer::isRunning);
        if (!brokerAvailable || !listenersRunning) {
            return Health.down()
                    .withDetail("brokerAvailable", brokerAvailable)
                    .withDetail("listenersRunning", listenersRunning)
                    .withDetail("listenerCount", containers.size())
                    .build();
        }
        return Health.up()
                .withDetail("brokerAvailable", true)
                .withDetail("listenersRunning", true)
                .withDetail("listenerCount", containers.size())
                .withDetail("lastSuccessfulProbe", lastSuccessfulProbe)
                .build();
    }

    private void reportUnavailable(Exception failure) {
        if (unavailableReported.compareAndSet(false, true)) {
            log.warn("Kafka is unavailable; analytics listeners will retry startup", failure);
        }
    }
}
