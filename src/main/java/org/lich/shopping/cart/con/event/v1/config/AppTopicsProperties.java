package org.lich.shopping.cart.con.event.v1.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Source topics (the ones the producer project writes). Dead-letter topics are always {@code <topic>.DLT}. */
@ConfigurationProperties(prefix = "app.topics")
public record AppTopicsProperties(
        String realtimeJson, String realtimeString,
        String batchJson, String batchString,
        String microBatchJson, String microBatchString) {
}
