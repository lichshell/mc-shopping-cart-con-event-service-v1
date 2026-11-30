package org.lich.shopping.cart.con.event.v1.service;

import java.time.Instant;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;

/** What the application kept for one successfully consumed record. */
public record ProcessedEvent(Channel channel, String topic, int partition, long offset, Instant processedAt, CartEvent event) {
}
