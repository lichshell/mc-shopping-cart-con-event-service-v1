package org.lich.shopping.cart.con.event.v1.consumer;

/** How records are handed to the application. */
public enum ConsumerPattern {
    /** Record listener: one record per call, offset committed after each record. */
    REAL_TIME,
    /** Batch listener: everything one poll returned (up to max-poll-records) as a list. */
    BATCH,
    /** Batch listener that pauses a short window between polls, so each call carries one window of records. */
    MICRO_BATCH
}
