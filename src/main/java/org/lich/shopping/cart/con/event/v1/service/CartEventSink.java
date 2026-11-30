package org.lich.shopping.cart.con.event.v1.service;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;

/**
 * Where consumed events end up. The demo implementation is an in-memory store; a real application would write to a
 * database, call a service, and so on. Implementations must be idempotent: Kafka delivers at least once.
 */
public interface CartEventSink {

    /** @return {@code true} if the event was new, {@code false} if it was a duplicate (same eventId) and was ignored */
    boolean accept(ProcessedEvent event);

    /** Called after a list-style listener handled {@code size} records. */
    default void onBatch(Channel channel, int size) {
    }
}
