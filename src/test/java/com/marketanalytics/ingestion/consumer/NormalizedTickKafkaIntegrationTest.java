package com.marketanalytics.ingestion.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerCoordinator;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerProperties;
import com.marketanalytics.analytics.trigger.AnalyticsTriggerWorkRepository;
import com.marketanalytics.ingestion.config.AnalyticsKafkaProperties;
import com.marketanalytics.ingestion.config.KafkaTopicSubscriptionConfig;
import com.marketanalytics.ingestion.deserializer.CandleBarDeserializer;
import com.marketanalytics.ingestion.deserializer.MarketEventEnvelopeDeserializer;
import com.marketanalytics.ingestion.deserializer.NormalizedTickDeserializer;
import com.marketanalytics.ingestion.handler.InvalidMarketEventHandler;
import com.marketanalytics.ingestion.handler.NormalizedTickEventHandler;
import com.marketanalytics.ingestion.idempotency.EventDeduplicationService;
import com.marketanalytics.ingestion.model.EventProcessingResult;
import com.marketanalytics.instrument.model.OptionContractMetadata;
import com.marketanalytics.instrument.model.OptionContractMetadata.OptionType;
import com.marketanalytics.instrument.resolver.AnalyticsInstrumentResolver;
import com.marketanalytics.instrument.service.InstrumentRegistryService;
import com.marketanalytics.marketstate.service.MarketStateService;
import com.marketanalytics.marketstate.model.OptionMarketState;
import com.marketanalytics.pricing.model.PricingModelType;
import com.marketanalytics.pricing.service.OptionPricingService;
import com.marketanalytics.publishing.service.OptionAnalyticsProcessingService;
import com.marketanalytics.synchronization.freshness.StaleObservationPolicy;
import com.marketanalytics.synchronization.model.SynchronizationResult.SynchronizationStatus;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventAction;
import com.marketanalytics.synchronization.ordering.LateEventHandler.LateEventDecision;
import com.marketanalytics.synchronization.service.MarketSnapshotBuilder;
import com.marketanalytics.api.model.OptionAnalyticsProcessingResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest(classes = NormalizedTickKafkaIntegrationTest.TestConfiguration.class)
@EmbeddedKafka(partitions = 1, topics = NormalizedTickKafkaIntegrationTest.TEST_TOPIC)
class NormalizedTickKafkaIntegrationTest {

    static final String TEST_TOPIC = "test.marketdata.ticks.normalized";
    private static final long TEST_INSTRUMENT_TOKEN = 12001L;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void syntheticService1EventTraversesIsolatedKafkaAndS2EnvelopeConsumer() throws Exception {
        AnalyticsKafkaProperties defaults = AnalyticsKafkaProperties.defaultProperties();
        AnalyticsKafkaProperties testProperties = new AnalyticsKafkaProperties(
                "synthetic-ingestion-test",
                TEST_TOPIC,
                "test.marketdata.candles.1m",
                "test.marketdata.candles.5m",
                "test.marketdata.candles.15m",
                "test.marketdata.candles.htf",
                "test.marketdata.candles.corrected",
                "test.marketdata.system.events",
                "test.marketdata.quality.dlq",
                "test.marketanalytics.ingestion.invalid.dlq",
                1,
                defaults.candleConsumerConcurrency(),
                defaults.maxPollRecords(),
                defaults.retryBackoffIntervalMs(),
                defaults.maxRetryAttempts(),
                defaults.deduplicationTtlHours()
        );
        MarketEventEnvelopeDeserializer deserializer = new MarketEventEnvelopeDeserializer(
                new ObjectMapper(),
                new NormalizedTickDeserializer(),
                new CandleBarDeserializer(),
                new com.marketanalytics.ingestion.deserializer.CandleCorrectionDeserializer(new CandleBarDeserializer()),
                new KafkaTopicSubscriptionConfig(testProperties)
        );
        MarketStateService marketStateService = mock(MarketStateService.class);
        MarketSnapshotBuilder snapshotBuilder = mock(MarketSnapshotBuilder.class);
        InstrumentRegistryService registry = mock(InstrumentRegistryService.class);
        OptionAnalyticsProcessingService processingService = mock(OptionAnalyticsProcessingService.class);
        OptionPricingService pricingService = mock(OptionPricingService.class);
        StaleObservationPolicy freshnessPolicy = mock(StaleObservationPolicy.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        EventDeduplicationService deduplicationService =
                new EventDeduplicationService(mock(StringRedisTemplate.class), testProperties);
        UUID masterVersion = UUID.randomUUID();
        OptionContractMetadata option = OptionContractMetadata.createIndexOption(
                TEST_INSTRUMENT_TOKEN,
                masterVersion,
                "NIFTY26NOV22000CE",
                "NIFTY",
                LocalDate.now().plusDays(30),
                new BigDecimal("22000"),
                OptionType.CE,
                "NFO",
                "NFO-OPT",
                25,
                new BigDecimal("0.05"),
                true
        );
        Instant eventTime = Instant.parse("2026-11-10T09:30:00Z");
        when(snapshotBuilder.evaluateEventOrdering(TEST_INSTRUMENT_TOKEN, null, eventTime, eventTime))
                .thenReturn(new LateEventDecision(LateEventAction.PROCESS_NORMALLY, true, true, "chronological"));
        when(marketStateService.processTickObservation(any()))
                .thenReturn(new MarketStateService.StateMutationResult(
                        TEST_INSTRUMENT_TOKEN, true, option, null, "updated"
                ));
        OptionMarketState optionState = mock(OptionMarketState.class);
        when(optionState.identity()).thenReturn(option.identity());
        when(optionState.isFreshAt(any(Instant.class), any(Duration.class))).thenReturn(true);
        when(marketStateService.getOptionStateByToken(TEST_INSTRUMENT_TOKEN))
                .thenReturn(Optional.of(optionState));
        when(registry.getAllActiveInstruments()).thenReturn(List.of());
        when(registry.resolveLiveTickInstrument(TEST_INSTRUMENT_TOKEN)).thenReturn(
                new AnalyticsInstrumentResolver.InstrumentResolutionResult(
                        TEST_INSTRUMENT_TOKEN,
                        AnalyticsInstrumentResolver.ResolutionStatus.RESOLVED_ACTIVE,
                        option,
                        "active"
                )
        );
        when(pricingService.getConfiguredModelType()).thenReturn(PricingModelType.BLACK_SCHOLES_MERTON);
        when(freshnessPolicy.getMaxUnderlyingSpotAge()).thenReturn(Duration.ofSeconds(5));
        when(freshnessPolicy.getMaxOptionQuoteAge()).thenReturn(Duration.ofSeconds(5));
        when(processingService.processOption(anyLong(), isNull())).thenReturn(
                new OptionAnalyticsProcessingResult(
                        TEST_INSTRUMENT_TOKEN,
                        true,
                        SynchronizationStatus.SYNCHRONIZED_VALID,
                        eventTime,
                        null,
                        null,
                        true,
                        null,
                        null,
                        false,
                        "synthetic calculation accepted"
                )
        );
        AnalyticsTriggerCoordinator triggerCoordinator = new AnalyticsTriggerCoordinator(
                new AnalyticsTriggerProperties(true, true, true, true, false,
                        20, 1, 0, 1, 4, 0, 0, 0, 1_000),
                registry,
                marketStateService,
                processingService,
                pricingService,
                freshnessPolicy,
                mock(AnalyticsTriggerWorkRepository.class),
                meterRegistry
        );
        NormalizedTickEventHandler handler = new NormalizedTickEventHandler(
                marketStateService,
                snapshotBuilder,
                deduplicationService,
                triggerCoordinator
        );
        var traceIds = mock(com.marketanalytics.observability.tracing.NumericTraceIdAllocator.class);
        org.mockito.Mockito.when(traceIds.nextId()).thenReturn("1234567890");
        NormalizedTickConsumer tickConsumer = new NormalizedTickConsumer(
                deserializer,
                deduplicationService,
                handler,
                mock(InvalidMarketEventHandler.class),
                traceIds
        );
        UUID eventId = UUID.randomUUID();
        String payload = """
                {
                  "metadata": {
                    "eventId": "%s",
                    "eventType": "TICK_NORMALIZED",
                    "schemaVersion": 1,
                    "instrumentToken": %d,
                    "timestamp": "2026-11-10T09:30:00Z"
                  },
                  "payload": {
                    "instrumentToken": %d,
                    "systemIngressTimestamp": "2026-11-10T09:30:00Z",
                    "lastPrice": 145.25,
                    "exchangeTimestamp": "2026-11-10T09:30:00Z",
                    "timestampSource": "EXCHANGE_WIRE"
                  }
                }
                """.formatted(eventId, TEST_INSTRUMENT_TOKEN, TEST_INSTRUMENT_TOKEN);

        Map<String, Object> consumerProperties =
                KafkaTestUtils.consumerProps("synthetic-ingestion-test", "false", embeddedKafka);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        Map<String, Object> producerProperties = KafkaTestUtils.producerProps(embeddedKafka);
        producerProperties.put("key.serializer", StringSerializer.class);
        producerProperties.put("value.serializer", StringSerializer.class);
        try {
            try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(consumerProperties);
                 KafkaProducer<String, String> producer =
                         new KafkaProducer<>(producerProperties)) {
                kafkaConsumer.subscribe(List.of(TEST_TOPIC));
                kafkaConsumer.poll(Duration.ofMillis(100));
                producer.send(new ProducerRecord<>(
                        TEST_TOPIC,
                        Long.toString(TEST_INSTRUMENT_TOKEN),
                        payload
                )).get(10, TimeUnit.SECONDS);

                ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofSeconds(10));
                var recordIterator = records.records(TEST_TOPIC).iterator();
                if (!recordIterator.hasNext()) {
                    throw new AssertionError("Synthetic event was not received from isolated Kafka");
                }
                ConsumerRecord<String, String> record = recordIterator.next();
                EventProcessingResult result = tickConsumer.processRecord(record);

                assertNotNull(result);
                assertEquals(true, result.shouldCommitOffset());
                assertEquals(eventId, result.eventId());
                verify(processingService, timeout(2_000)).processOption(TEST_INSTRUMENT_TOKEN, null);
            }
        } finally {
            triggerCoordinator.shutdown();
            meterRegistry.close();
        }
    }

    @org.springframework.context.annotation.Configuration
    static class TestConfiguration {}
}
