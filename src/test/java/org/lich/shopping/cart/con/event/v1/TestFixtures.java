package org.lich.shopping.cart.con.event.v1;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import org.lich.shopping.cart.con.event.v1.model.CartEventType;
import org.lich.shopping.cart.con.event.v1.model.CartItem;
import com.fasterxml.jackson.databind.ObjectMapper;

/** Shared builders for unit and integration tests. */
public final class TestFixtures {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    private TestFixtures() {
    }

    public static CartEvent event(String cartId) {
        return new CartEvent(UUID.randomUUID().toString(), CartEventType.ITEM_ADDED, cartId, "cust-1",
                List.of(new CartItem("SKU-1", "Coffee beans 1kg", 2, new BigDecimal("12.50"))),
                "EUR", new BigDecimal("25.00"), "2026-11-30T09:00:00Z");
    }

    public static String json(CartEvent event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
