package org.lich.shopping.cart.con.event.v1.consumer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.util.List;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.CartEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** Each listener must hand its records to the processor on the right channel, one by one or as a list. */
class PatternConsumersTest {

    private final CartEventProcessor processor = mock(CartEventProcessor.class);

    private static <V> ConsumerRecord<String, V> rec(V value) {
        return new ConsumerRecord<>("t", 0, 0L, "k", value);
    }

    @Test
    void realTime_delegatesOneRecordAtATime() {
        RealTimeCartConsumer consumer = new RealTimeCartConsumer(processor);
        ConsumerRecord<String, CartEvent> json = rec(new CartEvent());
        ConsumerRecord<String, String> text = rec("{}");

        consumer.onJson(json);
        consumer.onString(text);

        verify(processor).processRecord(json, new Channel(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA));
        verify(processor).processRecord(text, new Channel(ConsumerPattern.REAL_TIME, SerdeType.STRING));
        verifyNoMoreInteractions(processor);
    }

    @Test
    void batch_delegatesTheWholeList() {
        BatchCartConsumer consumer = new BatchCartConsumer(processor);
        List<ConsumerRecord<String, CartEvent>> json = List.of(rec(new CartEvent()), rec(new CartEvent()));
        List<ConsumerRecord<String, String>> text = List.of(rec("{}"));

        consumer.onJson(json);
        consumer.onString(text);

        verify(processor).processBatch(json, new Channel(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA));
        verify(processor).processBatch(text, new Channel(ConsumerPattern.BATCH, SerdeType.STRING));
        verifyNoMoreInteractions(processor);
    }

    @Test
    void microBatch_delegatesTheWholeList() {
        MicroBatchCartConsumer consumer = new MicroBatchCartConsumer(processor);
        List<ConsumerRecord<String, CartEvent>> json = List.of(rec(new CartEvent()));
        List<ConsumerRecord<String, String>> text = List.of(rec("{}"), rec("{}"));

        consumer.onJson(json);
        consumer.onString(text);

        verify(processor).processBatch(json, new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.JSON_SCHEMA));
        verify(processor).processBatch(text, new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.STRING));
        verifyNoMoreInteractions(processor);
    }
}
