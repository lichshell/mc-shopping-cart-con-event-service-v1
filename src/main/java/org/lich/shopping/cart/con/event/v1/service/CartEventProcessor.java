package org.lich.shopping.cart.con.event.v1.service;

import java.time.Clock;
import java.util.List;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.lich.shopping.cart.con.event.v1.util.ShoppintCartHelper;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

/**
 * The business side of every listener: converts the record value to a {@link CartEvent} and hands it to the sink.
 * The three patterns differ only in how records arrive (one by one or as a list), not in what is done with them.
 */
@Component
public class CartEventProcessor {

    public enum Outcome { PROCESSED, DUPLICATE, SKIPPED }

    private final CartEventParser parser;
    private final CartEventSink sink;
    private final Clock clock;

    public CartEventProcessor(CartEventParser parser, CartEventSink sink, Clock clock) {
        this.parser = parser;
        this.sink = sink;
        this.clock = clock;
    }

    /**
     * Handles one record.
     *
     * @throws InvalidCartEventException if the record can never be processed (non-retryable)
     */
    public Outcome processRecord(ConsumerRecord<String, ?> record, Channel channel) {
        ShoppintCartHelper.printMessageMetaData(record);
        Object value = record.value();
        if (value == null) {
            if (record.headers().lastHeader(SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER) != null) {
                // ErrorHandlingDeserializer swallowed the failure and left it in a header (always the case in batches)
                throw new InvalidCartEventException("value could not be deserialized: " + where(record));
            }
            return Outcome.SKIPPED; // tombstone, nothing to do for cart events
        }
        CartEvent event;
        if (value instanceof CartEvent typed) {
            event = typed;
        } else if (value instanceof String text) {
            event = parser.parse(text);
        } else {
            throw new InvalidCartEventException("unsupported value type " + value.getClass().getName() + ": " + where(record));
        }
        boolean fresh = sink.accept(new ProcessedEvent(
                channel, record.topic(), record.partition(), record.offset(), clock.instant(), event));
        return fresh ? Outcome.PROCESSED : Outcome.DUPLICATE;
    }

    /**
     * Handles a list in order. If record {@code i} fails, the records before it stay processed and the error handler
     * is told exactly which one failed ({@link BatchListenerFailedException}): it commits 0..i-1, retries or
     * dead-letters i, and redelivers i+1.. - so one bad record never poisons or re-runs the whole list.
     *
     * @return number of records handled
     */
    public int processBatch(List<? extends ConsumerRecord<String, ?>> records, Channel channel) {
        if (records.isEmpty()) {
            return 0;
        }
        for (int i = 0; i < records.size(); i++) {
            try {
                processRecord(records.get(i), channel);
            } catch (RuntimeException e) {
                if (i > 0) {
                    sink.onBatch(channel, i);
                }
                throw new BatchListenerFailedException(
                        "record " + i + " of " + records.size() + " failed (" + where(records.get(i)) + "): " + e.getMessage(), e, i);
            }
        }
        sink.onBatch(channel, records.size());
        return records.size();
    }

    private static String where(ConsumerRecord<?, ?> record) {
        return record.topic() + "-" + record.partition() + "@" + record.offset();
    }
}
