package org.lich.shopping.cart.con.event.v1.model;

/** Must stay in sync with the {@code eventType} enum in schemas/cart-event.schema.json. */
public enum CartEventType {
    CART_CREATED,
    ITEM_ADDED,
    ITEM_REMOVED,
    CART_CHECKED_OUT,
    CART_ABANDONED
}
