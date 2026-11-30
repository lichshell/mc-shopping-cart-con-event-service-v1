package org.lich.shopping.cart.con.event.v1.consumer;

import java.util.List;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.service.CartEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * (c) Micro-batch: the same list-style listener as the batch pattern; the difference is the container. It sleeps
 * {@code window} between polls (idleBetweenPolls), so records pile up on the broker for one window and are then
 * consumed together, periodically, with a small cap ({@code max-poll-records}) per call.
 */
@Component
public class MicroBatchCartConsumer {

    static final Channel JSON = new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.JSON_SCHEMA);
    static final Channel STRING = new Channel(ConsumerPattern.MICRO_BATCH, SerdeType.STRING);

    private final CartEventProcessor processor;

    public MicroBatchCartConsumer(CartEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "microbatch-json", topics = "${app.topics.micro-batch-json}",
            groupId = "${app.consumers.group-prefix}-microbatch-json", containerFactory = "microBatchJsonFactory")
    public void onJson(List<ConsumerRecord<String, CartEvent>> records) {
        processor.processBatch(records, JSON);
    }

    @KafkaListener(id = "microbatch-string", topics = "${app.topics.micro-batch-string}",
            groupId = "${app.consumers.group-prefix}-microbatch-string", containerFactory = "microBatchStringFactory")
    public void onString(List<ConsumerRecord<String, String>> records) {
        processor.processBatch(records, STRING);
    }
}
