package org.lich.shopping.cart.con.event.v1.config;

import java.util.function.BiConsumer;

import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;

/** Publishes through the delegate (the dead-letter publisher), then counts the record against its channel. */
class DeadLetterCounter implements ConsumerRecordRecoverer {

    private final BiConsumer<ConsumerRecord<?, ?>, Exception> delegate;
    private final ConsumerTopics topics;
    private final ProcessedEventStore store;

    DeadLetterCounter(BiConsumer<ConsumerRecord<?, ?>, Exception> delegate, ConsumerTopics topics, ProcessedEventStore store) {
        this.delegate = delegate;
        this.topics = topics;
        this.store = store;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Exception exception) {
        delegate.accept(record, exception); // if publishing fails this throws and the record is NOT counted / committed
        topics.channelOf(record.topic()).ifPresent(store::deadLettered);
    }
}
