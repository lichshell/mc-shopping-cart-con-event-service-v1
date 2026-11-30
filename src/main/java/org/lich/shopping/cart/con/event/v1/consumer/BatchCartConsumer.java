package org.lich.shopping.cart.con.event.v1.consumer;

import java.util.List;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.CartEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * (b) Batch: the listener receives the whole poll result as a list (up to {@code max-poll-records}; the fetch
 * settings make the broker accumulate data first, see {@code KafkaConsumerConfig}). Offsets are committed once per
 * list. If record i fails, {@code BatchListenerFailedException(i)} lets the error handler commit 0..i-1, retry or
 * dead-letter i, and redeliver the rest.
 */
@Component
public class BatchCartConsumer {

    static final Channel JSON = new Channel(ConsumerPattern.BATCH, SerdeType.JSON_SCHEMA);
    static final Channel STRING = new Channel(ConsumerPattern.BATCH, SerdeType.STRING);

    private final CartEventProcessor processor;

    public BatchCartConsumer(CartEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "batch-json", topics = "${app.topics.batch-json}",
            groupId = "${app.consumers.group-prefix}-batch-json", containerFactory = "batchJsonFactory")
    public void onJson(List<ConsumerRecord<String, CartEvent>> records) {
        processor.processBatch(records, JSON);
    }

    @KafkaListener(id = "batch-string", topics = "${app.topics.batch-string}",
            groupId = "${app.consumers.group-prefix}-batch-string", containerFactory = "batchStringFactory")
    public void onString(List<ConsumerRecord<String, String>> records) {
        processor.processBatch(records, STRING);
    }
}
