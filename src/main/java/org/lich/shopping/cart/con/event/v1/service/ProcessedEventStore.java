package org.lich.shopping.cart.con.event.v1.service;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.springframework.stereotype.Component;

/**
 * In-memory {@link CartEventSink} with per-channel counters, a bounded list of recent events and a bounded set of
 * seen event ids (idempotent consumer). Everything is lost on restart, which is fine for a demo.
 */
@Component
public class ProcessedEventStore implements CartEventSink {

    private static final class State {
        long processed;
        long duplicates;
        long deadLettered;
        long batches;
        int lastBatchSize;
        int maxBatchSize;
        final Deque<ProcessedEvent> recent = new ArrayDeque<>();
        final Set<String> seen = new LinkedHashSet<>();
    }

    private final int recentCapacity;
    private final int dedupeCapacity;
    private final Map<ConsumerPattern, Map<SerdeType, State>> state = new EnumMap<>(ConsumerPattern.class);

    public ProcessedEventStore() {
        this(1_000, 10_000);
    }

    ProcessedEventStore(int recentCapacity, int dedupeCapacity) {
        this.recentCapacity = recentCapacity;
        this.dedupeCapacity = dedupeCapacity;
        clear();
    }

    @Override
    public synchronized boolean accept(ProcessedEvent event) {
        State s = state(event.channel());
        if (!s.seen.add(event.event().getEventId())) {
            s.duplicates++;
            return false;
        }
        if (s.seen.size() > dedupeCapacity) {
            Iterator<String> oldest = s.seen.iterator();
            oldest.next();
            oldest.remove();
        }
        s.processed++;
        s.recent.addLast(event);
        if (s.recent.size() > recentCapacity) {
            s.recent.removeFirst();
        }
        return true;
    }

    @Override
    public synchronized void onBatch(Channel channel, int size) {
        State s = state(channel);
        s.batches++;
        s.lastBatchSize = size;
        s.maxBatchSize = Math.max(s.maxBatchSize, size);
    }

    public synchronized void deadLettered(Channel channel) {
        state(channel).deadLettered++;
    }

    /** Most recent events first; {@code null} filters mean "all". */
    public synchronized List<ProcessedEvent> recent(ConsumerPattern pattern, SerdeType serde, int limit) {
        List<ProcessedEvent> out = new ArrayList<>();
        for (ConsumerPattern p : ConsumerPattern.values()) {
            for (SerdeType t : SerdeType.values()) {
                if ((pattern == null || pattern == p) && (serde == null || serde == t)) {
                    out.addAll(state.get(p).get(t).recent);
                }
            }
        }
        out.sort((a, b) -> b.processedAt().compareTo(a.processedAt()));
        return out.size() > limit ? new ArrayList<>(out.subList(0, Math.max(limit, 0))) : out;
    }

    public synchronized List<ChannelStats> stats() {
        List<ChannelStats> out = new ArrayList<>();
        for (ConsumerPattern p : ConsumerPattern.values()) {
            for (SerdeType t : SerdeType.values()) {
                State s = state.get(p).get(t);
                out.add(new ChannelStats(p, t, s.processed, s.duplicates, s.deadLettered, s.batches, s.lastBatchSize, s.maxBatchSize));
            }
        }
        return out;
    }

    public synchronized ChannelStats stats(Channel channel) {
        return stats().stream()
                .filter(c -> c.pattern() == channel.pattern() && c.serde() == channel.serde())
                .findFirst().orElseThrow();
    }

    public synchronized void clear() {
        state.clear();
        for (ConsumerPattern p : ConsumerPattern.values()) {
            Map<SerdeType, State> bySerde = new EnumMap<>(SerdeType.class);
            for (SerdeType t : SerdeType.values()) {
                bySerde.put(t, new State());
            }
            state.put(p, bySerde);
        }
    }

    private State state(Channel channel) {
        return state.get(channel.pattern()).get(channel.serde());
    }
}
