package org.lich.shopping.cart.con.event.v1.config;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.InvalidCartEventException;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

/**
 * One listener container factory per (pattern, serde). Patterns differ in listener type, poll/fetch settings, ack
 * mode and pacing; serdes differ in the value deserializer. Failed records go to {@code <topic>.DLT}.
 */
@Configuration
public class KafkaConsumerConfig {

    // Confluent deserializer settings (string literals = the documented config keys)
    private static final String SCHEMA_REGISTRY_URL = "schema.registry.url";
    private static final String JSON_VALUE_TYPE = "json.value.type";
    private static final String JSON_FAIL_INVALID_SCHEMA = "json.fail.invalid.schema";

    private final String bootstrapServers;
    private final String schemaRegistryUrl;
    private final ConsumerProperties props;
    private final ConsumerRecordRecoverer recoverer;

    public KafkaConsumerConfig(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                               @Value("${app.kafka.schema-registry-url}") String schemaRegistryUrl,
                               ConsumerProperties props,
                               ConsumerRecordRecoverer cartDeadLetterRecoverer) {
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.props = props;
        this.recoverer = cartDeadLetterRecoverer;
    }

    // ------------------------------------------------------------------ shared pieces

    @Bean
    static Clock clock() {
        return Clock.systemUTC();
    }

    /** Static so it can be created before the (instance) config that needs it. */
    @Bean
    static ConsumerRecordRecoverer cartDeadLetterRecoverer(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                                           ConsumerTopics topics, ProcessedEventStore store) {
        return new DeadLetterCounter(deadLetterPublisher(bootstrapServers), topics, store);
    }

    static DeadLetterPublishingRecoverer deadLetterPublisher(String bootstrapServers) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // The record value can be raw bytes (deserialization failed), text (String serde) or a CartEvent (JSON Schema
        // serde, failed in the business code): one template per kind. First match wins, so the order matters.
        Map<Class<?>, KafkaOperations<? extends Object, ? extends Object>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<String, byte[]>(
                new DefaultKafkaProducerFactory<>(cfg, new StringSerializer(), new ByteArraySerializer())));
        templates.put(String.class, new KafkaTemplate<String, String>(
                new DefaultKafkaProducerFactory<>(cfg, new StringSerializer(), new StringSerializer())));
        templates.put(Object.class, new KafkaTemplate<String, Object>(
                new DefaultKafkaProducerFactory<>(cfg, new StringSerializer(), new JsonSerializer<Object>().noTypeInfo())));

        // partition -1 = let the producer partitioner choose (the key is the cartId, so a cart stays together)
        return new DeadLetterPublishingRecoverer(templates,
                (record, exception) -> new TopicPartition(ConsumerTopics.dltOf(record.topic()), -1));
    }

    /** Retry in place, then recover (dead-letter). One instance per factory: it keeps per-thread retry state. */
    DefaultErrorHandler errorHandler() {
        return errorHandler(recoverer, props.retry());
    }

    static DefaultErrorHandler errorHandler(ConsumerRecordRecoverer recoverer, ConsumerProperties.Retry retry) {
        FixedBackOff backOff = new FixedBackOff(retry.backoff().toMillis(), Math.max(0, retry.maxAttempts() - 1));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // Retrying cannot fix a bad payload: straight to the DLT. (Deserialization failures are non-retryable by default.)
        handler.addNotRetryableExceptions(InvalidCartEventException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    // ------------------------------------------------------------------ (a) real-time

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, CartEvent> realTimeJsonFactory() {
        return factory(jsonConsumerFactory("realtime-json", props.realTime().maxPollRecords(), 1, null),
                false, props.realTime().concurrency(), ContainerProperties.AckMode.RECORD, null);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> realTimeStringFactory() {
        return factory(stringConsumerFactory("realtime-string", props.realTime().maxPollRecords(), 1, null),
                false, props.realTime().concurrency(), ContainerProperties.AckMode.RECORD, null);
    }

    // ------------------------------------------------------------------ (b) batch

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, CartEvent> batchJsonFactory() {
        ConsumerProperties.Batch b = props.batch();
        return factory(jsonConsumerFactory("batch-json", b.maxPollRecords(), b.fetchMinBytes(), b.fetchMaxWait()),
                true, b.concurrency(), ContainerProperties.AckMode.BATCH, null);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> batchStringFactory() {
        ConsumerProperties.Batch b = props.batch();
        return factory(stringConsumerFactory("batch-string", b.maxPollRecords(), b.fetchMinBytes(), b.fetchMaxWait()),
                true, b.concurrency(), ContainerProperties.AckMode.BATCH, null);
    }

    // ------------------------------------------------------------------ (c) micro-batch

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, CartEvent> microBatchJsonFactory() {
        ConsumerProperties.MicroBatch m = props.microBatch();
        return factory(jsonConsumerFactory("microbatch-json", m.maxPollRecords(), 1, null),
                true, m.concurrency(), ContainerProperties.AckMode.BATCH, m.window());
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> microBatchStringFactory() {
        ConsumerProperties.MicroBatch m = props.microBatch();
        return factory(stringConsumerFactory("microbatch-string", m.maxPollRecords(), 1, null),
                true, m.concurrency(), ContainerProperties.AckMode.BATCH, m.window());
    }

    // ------------------------------------------------------------------ builders

    private <V> ConcurrentKafkaListenerContainerFactory<String, V> factory(ConsumerFactory<String, V> consumerFactory,
                                                                           boolean batchListener, int concurrency,
                                                                           ContainerProperties.AckMode ackMode,
                                                                           Duration idleBetweenPolls) {
        ConcurrentKafkaListenerContainerFactory<String, V> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(batchListener);
        factory.setConcurrency(concurrency);
        factory.setCommonErrorHandler(errorHandler());
        factory.getContainerProperties().setAckMode(ackMode);
        if (idleBetweenPolls != null) {
            // the micro-batch window: pause between polls so records accumulate, then consume them together
            factory.getContainerProperties().setIdleBetweenPolls(idleBetweenPolls.toMillis());
        }
        return factory;
    }

    /** Value = CartEvent via the Confluent deserializer, wrapped so that a bad record cannot crash the poll loop. */
    private ConsumerFactory<String, CartEvent> jsonConsumerFactory(String name, int maxPollRecords, int fetchMinBytes, Duration fetchMaxWait) {
        Map<String, Object> cfg = baseConfig(name, maxPollRecords, fetchMinBytes, fetchMaxWait);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        cfg.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaJsonSchemaDeserializer.class);
        cfg.put(SCHEMA_REGISTRY_URL, schemaRegistryUrl);
        cfg.put(JSON_VALUE_TYPE, CartEvent.class);
        // validate every payload against the schema registered under the writer's schema id; a violation is a poison pill
        cfg.put(JSON_FAIL_INVALID_SCHEMA, true);
        return new DefaultKafkaConsumerFactory<>(cfg);
    }

    /** Value = the JSON text; {@code CartEventParser} parses and validates it in the processing step. */
    private ConsumerFactory<String, String> stringConsumerFactory(String name, int maxPollRecords, int fetchMinBytes, Duration fetchMaxWait) {
        Map<String, Object> cfg = baseConfig(name, maxPollRecords, fetchMinBytes, fetchMaxWait);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(cfg);
    }

    private Map<String, Object> baseConfig(String name, int maxPollRecords, int fetchMinBytes, Duration fetchMaxWait) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, "cart-consumer-" + name);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, props.autoOffsetReset());
        // the listener container commits, according to its AckMode
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        cfg.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, fetchMinBytes);
        if (fetchMaxWait != null) {
            cfg.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, (int) fetchMaxWait.toMillis());
        }
        return cfg;
    }
}
