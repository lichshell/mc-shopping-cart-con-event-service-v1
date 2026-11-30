package org.lich.shopping.cart.con.event.v1.consumer;

/** One consumption lane: a pattern reading one serde's topic. There are 3 x 2 = 6 of them. */
public record Channel(ConsumerPattern pattern, SerdeType serde) {

    @Override
    public String toString() {
        return pattern + "/" + serde;
    }
}
