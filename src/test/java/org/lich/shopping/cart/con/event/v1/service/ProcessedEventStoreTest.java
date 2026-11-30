package org.lich.shopping.cart.con.event.v1.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.TestFixtures;
import org.junit.jupiter.api.Test;

class ProcessedEventStoreTest {

    private static final Channel RT_JSON = new Channel(ConsumerPattern.REAL_TIME, SerdeType.JSON_SCHEMA);
    private static final Channel B_STRING = new Channel(ConsumerPattern.BATCH, SerdeType.STRING);

    private static ProcessedEvent pe(Channel channel, CartEvent event, long offset) {
        return new ProcessedEvent(channel, "t", 0, offset, Instant.ofEpochSecond(offset), event);
    }

    @Test
    void aSecondDeliveryOfTheSameEventIdIsADuplicate() {
        ProcessedEventStore store = new ProcessedEventStore();
        CartEvent e = TestFixtures.event("c1");

        assertThat(store.accept(pe(RT_JSON, e, 1))).isTrue();
        assertThat(store.accept(pe(RT_JSON, e, 2))).isFalse();

        assertThat(store.stats(RT_JSON).processed()).isEqualTo(1);
        assertThat(store.stats(RT_JSON).duplicates()).isEqualTo(1);
    }

    @Test
    void channelsAreIndependent() {
        ProcessedEventStore store = new ProcessedEventStore();
        CartEvent e = TestFixtures.event("c1");

        assertThat(store.accept(pe(RT_JSON, e, 1))).isTrue();
        assertThat(store.accept(pe(B_STRING, e, 1))).isTrue();
    }

    @Test
    void batchStatsTrackCountLastAndMax() {
        ProcessedEventStore store = new ProcessedEventStore();
        store.onBatch(B_STRING, 5);
        store.onBatch(B_STRING, 2);

        assertThat(store.stats(B_STRING)).satisfies(s -> {
            assertThat(s.batches()).isEqualTo(2);
            assertThat(s.lastBatchSize()).isEqualTo(2);
            assertThat(s.maxBatchSize()).isEqualTo(5);
        });
    }

    @Test
    void deadLettersAreCounted() {
        ProcessedEventStore store = new ProcessedEventStore();
        store.deadLettered(RT_JSON);
        assertThat(store.stats(RT_JSON).deadLettered()).isEqualTo(1);
    }

    @Test
    void recentIsBoundedNewestFirstAndFilterable() {
        ProcessedEventStore store = new ProcessedEventStore(3, 100);
        for (int i = 1; i <= 5; i++) {
            store.accept(pe(RT_JSON, TestFixtures.event("c" + i), i));
        }
        store.accept(pe(B_STRING, TestFixtures.event("other"), 10));

        assertThat(store.recent(ConsumerPattern.REAL_TIME, null, 10)).extracting(ProcessedEvent::offset).containsExactly(5L, 4L, 3L);
        assertThat(store.recent(null, SerdeType.STRING, 10)).hasSize(1);
        assertThat(store.recent(null, null, 2)).hasSize(2);
    }

    @Test
    void theDedupeMemoryIsBounded() {
        ProcessedEventStore store = new ProcessedEventStore(100, 2);
        CartEvent first = TestFixtures.event("c1");
        store.accept(pe(RT_JSON, first, 1));
        store.accept(pe(RT_JSON, TestFixtures.event("c2"), 2));
        store.accept(pe(RT_JSON, TestFixtures.event("c3"), 3)); // evicts the id of `first`

        assertThat(store.accept(pe(RT_JSON, first, 4))).isTrue();
    }

    @Test
    void statsListsAllSixChannelsAndClearResetsThem() {
        ProcessedEventStore store = new ProcessedEventStore();
        store.accept(pe(RT_JSON, TestFixtures.event("c1"), 1));
        assertThat(store.stats()).hasSize(6);

        store.clear();

        assertThat(store.stats()).allSatisfy(s -> assertThat(s.processed()).isZero());
        assertThat(store.recent(null, null, 10)).isEmpty();
    }
}
