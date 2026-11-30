package org.lich.shopping.cart.con.event.v1.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.assertj.core.api.Assertions;
import org.lich.shopping.cart.con.event.v1.TestFixtures;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.SerializationUtils;

class CartEventProcessorTest {

    private static final Channel JSON = new Channel(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA);
    private static final Channel STRING = new Channel(ConsumerPattern.BATCH, SerdeType.STRING);

    private ProcessedEventStore store;
    private CartEventProcessor processor;

    @BeforeEach
    void setUp() {
        store = new ProcessedEventStore();
        processor = new CartEventProcessor(new CartEventParser(new ObjectMapper()), store,
                Clock.fixed(Instant.parse("2026-11-30T00:00:00Z"), ZoneOffset.UTC));
    }

    private static <V> ConsumerRecord<String, V> rec(long offset, V value) {
        return new ConsumerRecord<>("topic", 1, offset, "key", value);
    }

    @Test
    void aTypedEventIsStoredWithItsCoordinates() {
        CartEvent e = TestFixtures.event("c1");

        assertThat(processor.processRecord(rec(7, e), JSON)).isEqualTo(CartEventProcessor.Outcome.PROCESSED);

        ProcessedEvent stored = store.recent(null, null, 1).get(0);
        Assertions.assertThat(stored.event()).isEqualTo(e);
        assertThat(stored.topic()).isEqualTo("topic");
        assertThat(stored.partition()).isEqualTo(1);
        assertThat(stored.offset()).isEqualTo(7);
        assertThat(stored.processedAt()).isEqualTo("2026-11-30T00:00:00Z");
    }

    @Test
    void aStringValueIsParsedFirst() {
        CartEvent e = TestFixtures.event("c1");

        assertThat(processor.processRecord(rec(1, TestFixtures.json(e)), STRING)).isEqualTo(CartEventProcessor.Outcome.PROCESSED);
        Assertions.assertThat(store.recent(null, null, 1).get(0).event()).isEqualTo(e);
    }

    @Test
    void anInvalidStringIsRejectedAndNothingIsStored() {
        assertThatThrownBy(() -> processor.processRecord(rec(1, "{bad"), STRING)).isInstanceOf(InvalidCartEventException.class);
        assertThat(store.recent(null, null, 10)).isEmpty();
    }

    @Test
    void aRedeliveredEventIsADuplicate() {
        CartEvent e = TestFixtures.event("c1");
        processor.processRecord(rec(1, e), JSON);

        assertThat(processor.processRecord(rec(2, e), JSON)).isEqualTo(CartEventProcessor.Outcome.DUPLICATE);
        assertThat(store.stats(JSON).processed()).isEqualTo(1);
    }

    @Test
    void aTombstoneIsSkipped() {
        assertThat(processor.processRecord(rec(1, (CartEvent) null), JSON)).isEqualTo(CartEventProcessor.Outcome.SKIPPED);
    }

    @Test
    void aNullValueWithADeserializationHeaderIsInvalid() {
        ConsumerRecord<String, CartEvent> poisoned = rec(1, null);
        poisoned.headers().add(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, new byte[] {1});

        assertThatThrownBy(() -> processor.processRecord(poisoned, JSON))
                .isInstanceOf(InvalidCartEventException.class).hasMessageContaining("topic-1@1");
    }

    @Test
    void anUnsupportedValueTypeIsInvalid() {
        assertThatThrownBy(() -> processor.processRecord(rec(1, 42), JSON)).isInstanceOf(InvalidCartEventException.class);
    }

    @Test
    void aBatchIsProcessedInOrderAndCountedOnce() {
        List<ConsumerRecord<String, CartEvent>> batch = List.of(rec(1, TestFixtures.event("a")), rec(2, TestFixtures.event("b")), rec(3, TestFixtures.event("c")));

        assertThat(processor.processBatch(batch, JSON)).isEqualTo(3);

        assertThat(store.stats(JSON).processed()).isEqualTo(3);
        assertThat(store.stats(JSON).batches()).isEqualTo(1);
        assertThat(store.stats(JSON).maxBatchSize()).isEqualTo(3);
    }

    @Test
    void anEmptyBatchDoesNothing() {
        assertThat(processor.processBatch(List.of(), JSON)).isZero();
        assertThat(store.stats(JSON).batches()).isZero();
    }

    @Test
    void aFailureInTheMiddleReportsTheFailedIndex_andKeepsTheRecordsBeforeIt() {
        List<ConsumerRecord<String, String>> batch = List.of(
                rec(1, TestFixtures.json(TestFixtures.event("a"))), rec(2, TestFixtures.json(TestFixtures.event("b"))), rec(3, "{poison"), rec(4, TestFixtures.json(TestFixtures.event("d"))));

        assertThatThrownBy(() -> processor.processBatch(batch, STRING))
                .isInstanceOfSatisfying(BatchListenerFailedException.class, e -> {
                    assertThat(e.getIndex()).isEqualTo(2);
                    assertThat(e.getCause()).isInstanceOf(InvalidCartEventException.class);
                });

        assertThat(store.stats(STRING).processed()).isEqualTo(2); // 0 and 1 done, 3 left for the redelivery
        assertThat(store.stats(STRING).lastBatchSize()).isEqualTo(2);
    }

    @Test
    void aFailureOnTheFirstRecordRecordsNoBatch() {
        List<ConsumerRecord<String, String>> batch = List.of(rec(1, "{poison"));

        assertThatThrownBy(() -> processor.processBatch(batch, STRING))
                .isInstanceOfSatisfying(BatchListenerFailedException.class, e -> assertThat(e.getIndex()).isZero());
        assertThat(store.stats(STRING).batches()).isZero();
    }

    @Test
    void aTransientSinkFailureIsWrappedWithItsOwnCause() {
        CartEventSink failing = e -> {
            throw new IllegalStateException("db down");
        };
        CartEventProcessor p = new CartEventProcessor(new CartEventParser(new ObjectMapper()), failing, Clock.systemUTC());

        assertThatThrownBy(() -> p.processBatch(List.of(rec(1, TestFixtures.event("a"))), JSON))
                .isInstanceOfSatisfying(BatchListenerFailedException.class,
                        e -> assertThat(e.getCause()).isInstanceOf(IllegalStateException.class));
    }
}
