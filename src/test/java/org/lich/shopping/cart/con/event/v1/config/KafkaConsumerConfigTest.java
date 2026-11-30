package org.lich.shopping.cart.con.event.v1.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

/** The factories carry the whole difference between the three patterns; no broker needed to check it. */
class KafkaConsumerConfigTest {

    private static final AppTopicsProperties TOPICS = new AppTopicsProperties(
            "rt-json", "rt-string", "b-json", "b-string", "mb-json", "mb-string");

    private final ConsumerProperties props = new ConsumerProperties("grp", "earliest",
            new ConsumerProperties.Retry(3, Duration.ofMillis(10)),
            new ConsumerProperties.RealTime(3, 50),
            new ConsumerProperties.Batch(2, 500, 1024, Duration.ofMillis(500)),
            new ConsumerProperties.MicroBatch(1, 100, Duration.ofMillis(750)));

    private final KafkaConsumerConfig config = new KafkaConsumerConfig(
            "localhost:9092", "http://registry:8081", props, mock(org.springframework.kafka.listener.ConsumerRecordRecoverer.class));

    private static Map<String, Object> consumerProps(ConcurrentKafkaListenerContainerFactory<?, ?> f) {
        return f.getConsumerFactory().getConfigurationProperties();
    }

    private static ConcurrentMessageListenerContainer<?, ?> container(ConcurrentKafkaListenerContainerFactory<?, ?> f) {
        return f.createContainer("any-topic");
    }

    @Test
    void realTime_commitsPerRecord_withTheConfiguredConcurrency() {
        var factory = config.realTimeJsonFactory();

        assertThat(container(factory).getContainerProperties().getAckMode()).isEqualTo(AckMode.RECORD);
        assertThat(container(factory).getConcurrency()).isEqualTo(3);
        assertThat(container(factory).getContainerProperties().getIdleBetweenPolls()).isZero();
        assertThat(consumerProps(factory)).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
    }

    @Test
    void batch_accumulatesOnTheBrokerAndCommitsPerList() {
        var factory = config.batchStringFactory();

        assertThat(container(factory).getContainerProperties().getAckMode()).isEqualTo(AckMode.BATCH);
        assertThat(container(factory).getConcurrency()).isEqualTo(2);
        assertThat(consumerProps(factory))
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500)
                .containsEntry(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024)
                .containsEntry(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
    }

    @Test
    void microBatch_pausesAWindowBetweenPolls() {
        var factory = config.microBatchJsonFactory();

        assertThat(container(factory).getContainerProperties().getIdleBetweenPolls()).isEqualTo(750);
        assertThat(container(factory).getContainerProperties().getAckMode()).isEqualTo(AckMode.BATCH);
        assertThat(consumerProps(factory)).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
    }

    @Test
    void jsonFactories_wrapTheConfluentDeserializer_andValidate() {
        for (var factory : java.util.List.of(config.realTimeJsonFactory(), config.batchJsonFactory(), config.microBatchJsonFactory())) {
            Map<String, Object> p = consumerProps(factory);
            assertThat(p).containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
            assertThat(p).containsEntry(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaJsonSchemaDeserializer.class);
            assertThat(p).containsEntry("schema.registry.url", "http://registry:8081");
            assertThat(p).containsEntry("json.fail.invalid.schema", true);
        }
    }

    @Test
    void stringFactories_usePlainStringDeserializer_andNeverAutoCommit() {
        for (var factory : java.util.List.of(config.realTimeStringFactory(), config.batchStringFactory(), config.microBatchStringFactory())) {
            Map<String, Object> p = consumerProps(factory);
            assertThat(p).containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            assertThat(p).containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            assertThat(p).containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        }
    }

    @Test
    void consumerTopics_mapEachTopicToItsChannel_andNameTheDlt() {
        ConsumerTopics topics = new ConsumerTopics(TOPICS);

        assertThat(topics.channelOf("b-string")).contains(new Channel(ConsumerPattern.BATCH, SerdeType.STRING));
        assertThat(topics.channelOf("rt-json")).contains(new Channel(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA));
        assertThat(topics.channelOf("unknown")).isEqualTo(Optional.empty());
        assertThat(ConsumerTopics.dltOf("b-string")).isEqualTo("b-string.DLT");
    }

    @Test
    @SuppressWarnings("unchecked")
    void deadLetterCounter_publishesThenCounts() {
        BiConsumer<ConsumerRecord<?, ?>, Exception> publisher = mock(BiConsumer.class);
        ProcessedEventStore store = new ProcessedEventStore();
        DeadLetterCounter counter = new DeadLetterCounter(publisher, new ConsumerTopics(TOPICS), store);
        ConsumerRecord<String, String> record = new ConsumerRecord<>("b-string", 0, 5L, "k", "v");

        counter.accept(record, new RuntimeException("boom"));

        verify(publisher).accept(org.mockito.ArgumentMatchers.eq(record), org.mockito.ArgumentMatchers.any(RuntimeException.class));
        assertThat(store.stats(new Channel(ConsumerPattern.BATCH, SerdeType.STRING)).deadLettered()).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void deadLetterCounter_doesNotCountWhenPublishingFails() {
        BiConsumer<ConsumerRecord<?, ?>, Exception> publisher = mock(BiConsumer.class);
        org.mockito.Mockito.doThrow(new IllegalStateException("dlt down")).when(publisher).accept(any(), any());
        ProcessedEventStore store = new ProcessedEventStore();
        DeadLetterCounter counter = new DeadLetterCounter(publisher, new ConsumerTopics(TOPICS), store);

        try {
            counter.accept(new ConsumerRecord<>("b-string", 0, 5L, "k", "v"), new RuntimeException("boom"));
        } catch (IllegalStateException expected) {
            // the error handler sees this and keeps the record (no commit) instead of losing it
        }

        assertThat(store.stats(new Channel(ConsumerPattern.BATCH, SerdeType.STRING)).deadLettered()).isZero();
    }
}
