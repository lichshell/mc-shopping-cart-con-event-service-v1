package org.lich.shopping.cart.con.event.v1.service;

import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;

/** Counters of one channel. {@code batches}/{@code *BatchSize} stay 0 for the real-time pattern. */
public record ChannelStats(ConsumerPattern pattern, SerdeType serde, long processed, long duplicates, long deadLettered,
                           long batches, int lastBatchSize, int maxBatchSize) {
}
