package org.lich.shopping.cart.con.event.v1.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Per-pattern consumer tuning, see {@code app.consumers} in application.yml. */
@ConfigurationProperties(prefix = "app.consumers")
public record ConsumerProperties(
        String groupPrefix,
        String autoOffsetReset,
        Retry retry,
        RealTime realTime,
        Batch batch,
        MicroBatch microBatch) {

    /** {@code maxAttempts} counts the first delivery, so 3 = one try + two retries. */
    public record Retry(int maxAttempts, Duration backoff) {
    }

    public record RealTime(int concurrency, int maxPollRecords) {
    }

    public record Batch(int concurrency, int maxPollRecords, int fetchMinBytes, Duration fetchMaxWait) {
    }

    public record MicroBatch(int concurrency, int maxPollRecords, Duration window) {
    }
}
