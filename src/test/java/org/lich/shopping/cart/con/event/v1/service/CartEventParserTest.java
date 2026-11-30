package org.lich.shopping.cart.con.event.v1.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.assertj.core.api.Assertions;
import org.lich.shopping.cart.con.event.v1.TestFixtures;
import org.junit.jupiter.api.Test;

class CartEventParserTest {

    private final CartEventParser parser = new CartEventParser(new ObjectMapper());

    @Test
    void aWellFormedEventIsParsed() {
        CartEvent expected = TestFixtures.event("cart-1");
        Assertions.assertThat(parser.parse(TestFixtures.json(expected))).isEqualTo(expected);
    }

    @Test
    void blankPayloadIsInvalid() {
        assertThatThrownBy(() -> parser.parse("  ")).isInstanceOf(InvalidCartEventException.class);
        assertThatThrownBy(() -> parser.parse(null)).isInstanceOf(InvalidCartEventException.class);
    }

    @Test
    void textThatIsNotJsonIsInvalid() {
        assertThatThrownBy(() -> parser.parse("{not json"))
                .isInstanceOf(InvalidCartEventException.class).hasMessageContaining("not valid JSON");
    }

    @Test
    void schemaViolationsAreInvalid() {
        CartEvent bad = TestFixtures.event("cart-1");
        bad.setCurrency("euro");
        assertThatThrownBy(() -> parser.parse(TestFixtures.json(bad)))
                .isInstanceOf(InvalidCartEventException.class).hasMessageContaining("schema");
    }

    @Test
    void aMissingRequiredFieldIsInvalid() {
        CartEvent bad = TestFixtures.event("cart-1");
        bad.setCartId(null);
        assertThatThrownBy(() -> parser.parse(TestFixtures.json(bad))).isInstanceOf(InvalidCartEventException.class);
    }
}
