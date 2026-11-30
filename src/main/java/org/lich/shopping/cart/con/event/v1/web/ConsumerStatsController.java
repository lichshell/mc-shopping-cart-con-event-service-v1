package org.lich.shopping.cart.con.event.v1.web;

import java.util.List;
import java.util.Map;

import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.service.ChannelStats;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEvent;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Read-only view of what the consumers did, so a run can be checked with curl. */
@RestController
@RequestMapping("/api/consumers")
public class ConsumerStatsController {

    private final ProcessedEventStore store;

    public ConsumerStatsController(ProcessedEventStore store) {
        this.store = store;
    }

    /** Counters for all 6 channels (pattern x serde). */
    @GetMapping("/stats")
    public List<ChannelStats> stats() {
        return store.stats();
    }

    /** Most recent consumed events, newest first. Filters are optional. */
    @GetMapping("/events")
    public List<ProcessedEvent> events(@RequestParam(required = false) ConsumerPattern pattern,
                                       @RequestParam(required = false) SerdeType serde,
                                       @RequestParam(defaultValue = "20") int limit) {
        return store.recent(pattern, serde, Math.min(Math.max(limit, 1), 500));
    }

    /** Forget counters, recent events and the dedupe memory (demo convenience; offsets are not touched). */
    @DeleteMapping("/events")
    public ResponseEntity<Map<String, String>> reset() {
        store.clear();
        return ResponseEntity.ok(Map.of("status", "cleared"));
    }
}
