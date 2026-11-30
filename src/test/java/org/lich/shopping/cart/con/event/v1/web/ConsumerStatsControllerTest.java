package org.lich.shopping.cart.con.event.v1.web;

import static org.lich.shopping.cart.con.event.v1.TestFixtures.event;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;

import org.lich.shopping.cart.con.event.v1.consumer.Channel;
import org.lich.shopping.cart.con.event.v1.consumer.ConsumerPattern;
import org.lich.shopping.cart.con.event.v1.consumer.SerdeType;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEvent;
import org.lich.shopping.cart.con.event.v1.service.ProcessedEventStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ConsumerStatsControllerTest {

    private final ProcessedEventStore store = new ProcessedEventStore();
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new ConsumerStatsController(store)).build();
        store.accept(new ProcessedEvent(new Channel(ConsumerPattern.BATCH, SerdeType.STRING), "t", 0, 1, Instant.now(), event("c1")));
    }

    @Test
    void statsListsAllSixChannels() throws Exception {
        mvc.perform(get("/api/consumers/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(6))
                .andExpect(jsonPath("$[?(@.pattern=='BATCH' && @.serde=='STRING')].processed").value(1));
    }

    @Test
    void eventsCanBeFilteredByPatternAndSerde() throws Exception {
        mvc.perform(get("/api/consumers/events?pattern=BATCH&serde=STRING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].event.cartId").value("c1"));
        mvc.perform(get("/api/consumers/events?pattern=REAL_TIME"))
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    void deleteClearsEverything() throws Exception {
        mvc.perform(delete("/api/consumers/events")).andExpect(status().isOk());
        mvc.perform(get("/api/consumers/events")).andExpect(jsonPath("$.length()").value(0));
    }
}
