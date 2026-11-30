package org.lich.shopping.cart.con.event.v1.it;

import static org.lich.shopping.cart.con.event.v1.TestFixtures.event;
import static org.lich.shopping.cart.con.event.v1.TestFixtures.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.CartEventSink;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEvent;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.StreamUtils;

/**
 * Integration tests: real Spring context, real listener containers, in-JVM broker ({@code @EmbeddedKafka}) and the
 * Confluent in-memory registry ({@code mock://}). Test producers write to the source topics, the application consumes
 * them, and dead-lettered records are read back from the {@code .DLT} topics. No Docker needed; runs with
 * {@code mvn verify}.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.schema-registry-url=mock://consumer-it",
        "app.consumers.retry.backoff=50ms",
        "app.consumers.micro-batch.window=300ms",
        "app.consumers.batch.fetch-max-wait=200ms"
})
@EmbeddedKafka(partitions = 3, topics = {
        "cart-events-realtime-json", "cart-events-realtime-string",
        "cart-events-batch-json", "cart-events-batch-string",
        "cart-events-microbatch-json", "cart-events-microbatch-string",
        "cart-events-realtime-json.DLT", "cart-events-realtime-string.DLT",
        "cart-events-batch-json.DLT", "cart-events-batch-string.DLT",
        "cart-events-microbatch-json.DLT", "cart-events-microbatch-string.DLT"
})
class ConsumerPatternsIT {

    private static final String SR_SCOPE = "consumer-it";
    private static final String SR_URL = "mock://" + SR_SCOPE;
    private static final Duration WAIT = Duration.ofSeconds(30);

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired
    ProcessedEventStore store;
    @Autowired FlakySink flaky;

    /** Wraps the real store: events whose id starts with "flaky-" fail twice before they are accepted. */
    @TestConfiguration
    static class Config {
        @Bean
        @Primary
        FlakySink flakySink(ProcessedEventStore store) {
            return new FlakySink(store);
        }
    }

    static class FlakySink implements CartEventSink {
        private final ProcessedEventStore delegate;
        final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        final List<String> accepted = new CopyOnWriteArrayList<>();

        FlakySink(ProcessedEventStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean accept(ProcessedEvent event) {
            String id = event.event().getEventId();
            if (id.startsWith("flaky-") && attempts.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet() <= 2) {
                throw new IllegalStateException("transient failure for " + id);
            }
            boolean fresh = delegate.accept(event);
            accepted.add(id);
            return fresh;
        }

        @Override
        public void onBatch(Channel channel, int size) {
            delegate.onBatch(channel, size);
        }
    }

    // ------------------------------------------------------------------ topic/channel matrix

    record Lane(ConsumerPattern pattern, SerdeType serde, String topic) {
        Channel channel() {
            return new Channel(pattern, serde);
        }
    }

    static Stream<Arguments> lanes() {
        return Stream.of(
                Arguments.of(new Lane(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA, "cart-events-realtime-json")),
                Arguments.of(new Lane(ConsumerPattern.REAL_TIME, SerdeType.STRING, "cart-events-realtime-string")),
                Arguments.of(new Lane(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA, "cart-events-batch-json")),
                Arguments.of(new Lane(ConsumerPattern.BATCH, SerdeType.STRING, "cart-events-batch-string")),
                Arguments.of(new Lane(ConsumerPattern.MICRO_BATCH, SerdeType.JSON_SCHEMA, "cart-events-microbatch-json")),
                Arguments.of(new Lane(ConsumerPattern.MICRO_BATCH, SerdeType.STRING, "cart-events-microbatch-string")));
    }

    static Stream<Arguments> stringLanes() {
        return lanes().filter(a -> ((Lane) a.get()[0]).serde() == SerdeType.STRING);
    }

    static Stream<Arguments> stringBatchLanes() {
        return stringLanes().filter(a -> ((Lane) a.get()[0]).pattern() != ConsumerPattern.REAL_TIME);
    }

    static Stream<Arguments> batchLanes() {
        return lanes().filter(a -> ((Lane) a.get()[0]).pattern() != ConsumerPattern.REAL_TIME);
    }

    @BeforeEach
    void registerSchemas() throws Exception {
        // Same rule as the producer IT: the scoped mock client must know the JSON provider, and whoever creates the scope first wins.
        SchemaRegistryClient client = MockSchemaRegistry.getClientForScope(SR_SCOPE, List.of(new JsonSchemaProvider()));
        String schemaText = StreamUtils.copyToString(
                getClass().getResourceAsStream("/schemas/cart-event.schema.json"), StandardCharsets.UTF_8);
        for (String subject : List.of("cart-events-realtime-json-value", "cart-events-batch-json-value", "cart-events-microbatch-json-value")) {
            client.register(subject, new JsonSchema(schemaText));
        }
    }

    // ------------------------------------------------------------------ happy path, 3 patterns x 2 serdes

    @ParameterizedTest(name = "{0}")
    @MethodSource("lanes")
    void everyLane_consumesValidEvents(Lane lane) {
        String cartId = "ok-" + id();
        List<CartEvent> sent = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            CartEvent e = event(cartId);
            sent.add(e);
            send(lane, e);
        }

        awaitProcessed(lane, cartId, 5);

        List<ProcessedEvent> got = forCart(lane, cartId);
        assertThat(got).extracting(p -> p.event().getEventId())
                .containsExactlyInAnyOrderElementsOf(sent.stream().map(CartEvent::getEventId).toList());
        assertThat(got).allSatisfy(p -> assertThat(p.topic()).isEqualTo(lane.topic()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lanes")
    void everyLane_consumesOneCartInTheOrderItWasWritten(Lane lane) {
        String cartId = "order-" + id();
        List<String> sentIds = new ArrayList<>();
        try (Producer<String, Object> p = producer(lane)) {
            for (int i = 0; i < 10; i++) {
                CartEvent e = event(cartId); // same key -> same partition -> consumed in offset order
                sentIds.add(e.getEventId());
                p.send(new ProducerRecord<>(lane.topic(), cartId, valueFor(lane, e)));
            }
            p.flush();
        }

        awaitProcessed(lane, cartId, 10);

        assertThat(flaky.accepted.stream().filter(sentIds::contains).toList()).containsExactlyElementsOf(sentIds);
    }

    // ------------------------------------------------------------------ the patterns really differ

    @ParameterizedTest(name = "{0}")
    @MethodSource("batchLanes")
    void listLanes_receiveManyRecordsPerCall(Lane lane) {
        String cartId = "burst-" + id();
        long before = store.stats(lane.channel()).processed();
        try (Producer<String, Object> p = producer(lane)) {
            for (int i = 0; i < 60; i++) {
                p.send(new ProducerRecord<>(lane.topic(), cartId, valueFor(lane, event(cartId))));
            }
            p.flush();
        }

        await().atMost(WAIT).untilAsserted(() ->
                assertThat(store.stats(lane.channel()).processed() - before).isEqualTo(60));

        assertThat(store.stats(lane.channel()).maxBatchSize()).isGreaterThan(1);
        assertThat(store.stats(lane.channel()).batches()).isLessThan(store.stats(lane.channel()).processed());
    }

    @Test
    void realTime_neverReportsBatches() {
        Lane lane = new Lane(ConsumerPattern.REAL_TIME, SerdeType.STRING, "cart-events-realtime-string");
        String cartId = "rt-nb-" + id();
        send(lane, event(cartId));
        awaitProcessed(lane, cartId, 1);

        assertThat(store.stats(lane.channel()).batches()).isZero();
    }

    // ------------------------------------------------------------------ poison pills -> DLT, consumer keeps going

    @Test
    void jsonSchemaTopic_garbageBytesGoToTheDlt_andTheNextEventIsStillConsumed() {
        Lane lane = new Lane(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA, "cart-events-realtime-json");
        String cartId = "poison-" + id();
        sendRaw(lane.topic(), cartId, new byte[] {0, 1, 2, 3, 4, 5, 6, 7});
        send(lane, event(cartId));

        awaitProcessed(lane, cartId, 1);
        List<ConsumerRecord<String, byte[]>> dlt = readDlt(lane.topic(), cartId, 1);

        assertThat(dlt).hasSize(1);
        assertThat(dlt.get(0).value()).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
        assertThat(new String(dlt.get(0).headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(), StandardCharsets.UTF_8))
                .isEqualTo(lane.topic());
        assertThat(dlt.get(0).headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN)).isNotNull();
    }

    @Test
    void jsonSchemaTopic_aSchemaViolationGoesToTheDlt() throws Exception {
        Lane lane = new Lane(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA, "cart-events-batch-json");
        String cartId = "violation-" + id();
        CartEvent bad = event(cartId);
        bad.setCurrency("euro"); // schema requires ^[A-Z]{3}$

        // a writer that does NOT validate, so the bad payload actually reaches the topic (with a valid schema id)
        Map<String, Object> cfg = baseProducerConfig(KafkaJsonSchemaSerializer.class);
        cfg.put("json.fail.invalid.schema", false);
        try (Producer<String, CartEvent> p = new KafkaProducer<>(cfg)) {
            p.send(new ProducerRecord<>(lane.topic(), cartId, bad)).get();
        }
        send(lane, event(cartId));

        awaitProcessed(lane, cartId, 1);
        assertThat(readDlt(lane.topic(), cartId, 1)).hasSize(1);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stringLanes")
    void stringTopics_malformedAndSchemaInvalidTextGoToTheDlt(Lane lane) {
        String cartId = "str-bad-" + id();
        CartEvent invalid = event(cartId);
        invalid.setCurrency("euro");
        sendRaw(lane.topic(), cartId, "{not json".getBytes(StandardCharsets.UTF_8));
        sendRaw(lane.topic(), cartId, json(invalid).getBytes(StandardCharsets.UTF_8));
        send(lane, event(cartId));

        awaitProcessed(lane, cartId, 1);
        assertThat(readDlt(lane.topic(), cartId, 2)).hasSize(2);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stringBatchLanes")
    void aBadRecordInTheMiddleOfABatch_onlyThatRecordIsDeadLettered(Lane lane) {
        String cartId = "partial-" + id();
        try (Producer<String, Object> p = producer(lane)) {
            for (int i = 0; i < 2; i++) {
                p.send(new ProducerRecord<>(lane.topic(), cartId, valueFor(lane, event(cartId))));
            }
            p.send(new ProducerRecord<>(lane.topic(), cartId, "{poison"));
            for (int i = 0; i < 2; i++) {
                p.send(new ProducerRecord<>(lane.topic(), cartId, valueFor(lane, event(cartId))));
            }
            p.flush();
        }

        awaitProcessed(lane, cartId, 4);
        assertThat(readDlt(lane.topic(), cartId, 1)).hasSize(1);
        assertThat(forCart(lane, cartId)).hasSize(4); // nothing lost, nothing processed twice
    }

    // ------------------------------------------------------------------ retries and idempotence

    @Test
    void aTransientFailureIsRetried_andNotDeadLettered() {
        Lane lane = new Lane(ConsumerPattern.REAL_TIME, SerdeType.STRING, "cart-events-realtime-string");
        String cartId = "retry-" + id();
        CartEvent e = event(cartId);
        e.setEventId("flaky-" + id());
        long dltBefore = store.stats(lane.channel()).deadLettered();

        send(lane, e);

        awaitProcessed(lane, cartId, 1);
        assertThat(flaky.attempts.get(e.getEventId()).get()).isEqualTo(3); // two failures + the success
        assertThat(store.stats(lane.channel()).deadLettered()).isEqualTo(dltBefore);
    }

    @Test
    void aTransientFailureInsideABatchIsRetriedFromTheFailedRecord() {
        Lane lane = new Lane(ConsumerPattern.BATCH, SerdeType.STRING, "cart-events-batch-string");
        String cartId = "retry-batch-" + id();
        CartEvent flakyEvent = event(cartId);
        flakyEvent.setEventId("flaky-" + id());

        send(lane, event(cartId));
        send(lane, flakyEvent);
        send(lane, event(cartId));

        awaitProcessed(lane, cartId, 3);
        assertThat(forCart(lane, cartId)).hasSize(3);
    }

    @Test
    void aRedeliveredEventIdIsProcessedOnce() {
        Lane lane = new Lane(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA, "cart-events-realtime-json");
        String cartId = "dup-" + id();
        CartEvent e = event(cartId);
        long dupBefore = store.stats(lane.channel()).duplicates();

        send(lane, e);
        send(lane, e);

        await().atMost(WAIT).untilAsserted(() ->
                assertThat(store.stats(lane.channel()).duplicates() - dupBefore).isEqualTo(1));
        assertThat(forCart(lane, cartId)).hasSize(1);
    }

    // ------------------------------------------------------------------ helpers

    private static String id() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    private List<ProcessedEvent> forCart(Lane lane, String cartId) {
        return store.recent(lane.pattern(), lane.serde(), 500).stream()
                .filter(p -> cartId.equals(p.event().getCartId())).toList();
    }

    private void awaitProcessed(Lane lane, String cartId, int expected) {
        await().atMost(WAIT).untilAsserted(() -> assertThat(forCart(lane, cartId)).hasSize(expected));
    }

    private Object valueFor(Lane lane, CartEvent e) {
        return lane.serde() == SerdeType.JSON_SCHEMA ? e : json(e);
    }

    private void send(Lane lane, CartEvent e) {
        try (Producer<String, Object> p = producer(lane)) {
            p.send(new ProducerRecord<>(lane.topic(), e.getCartId(), valueFor(lane, e)));
            p.flush();
        }
    }

    private Map<String, Object> baseProducerConfig(Class<?> valueSerializer) {
        Map<String, Object> cfg = new HashMap<>(KafkaTestUtils.producerProps(broker));
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        cfg.put("schema.registry.url", SR_URL);
        // subjects were registered by hand, like against the docker registry
        cfg.put("auto.register.schemas", false);
        cfg.put("use.latest.version", true);
        cfg.put("latest.compatibility.strict", false);
        return cfg;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Producer<String, Object> producer(Lane lane) {
        Class<?> serializer = lane.serde() == SerdeType.JSON_SCHEMA ? KafkaJsonSchemaSerializer.class : StringSerializer.class;
        Map<String, Object> cfg = baseProducerConfig(serializer);
        if (lane.serde() == SerdeType.JSON_SCHEMA) {
            cfg.put("json.fail.invalid.schema", true);
        }
        return new KafkaProducer(cfg);
    }

    private void sendRaw(String topic, String key, byte[] value) {
        Map<String, Object> cfg = new HashMap<>(KafkaTestUtils.producerProps(broker));
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (Producer<String, byte[]> p = new KafkaProducer<>(cfg)) {
            p.send(new ProducerRecord<>(topic, key, value));
            p.flush();
        }
    }

    /** Reads {@code <topic>.DLT} until {@code expected} records for {@code key} arrived (or the wait is over). */
    private List<ConsumerRecord<String, byte[]>> readDlt(String sourceTopic, String key, int expected) {
        Map<String, Object> cfg = new HashMap<>(KafkaTestUtils.consumerProps("dlt-reader-" + id(), "false", broker));
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        List<ConsumerRecord<String, byte[]>> found = new ArrayList<>();
        try (Consumer<String, byte[]> consumer = new KafkaConsumer<>(cfg)) {
            consumer.subscribe(List.of(sourceTopic + ".DLT"));
            await().atMost(WAIT).until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(r -> {
                    if (key.equals(r.key())) {
                        found.add(r);
                    }
                });
                return found.size() >= expected;
            });
        }
        return found;
    }
}
