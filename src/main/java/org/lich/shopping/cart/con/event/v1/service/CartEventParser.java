package org.lich.shopping.cart.con.event.v1.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.io.UncheckedIOException;

import org.lich.shopping.cart.con.event.v1.model.CartEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import org.springframework.stereotype.Component;

/**
 * Turns the text of a String-serde record into a {@link CartEvent}. The String serde has no registry in the loop,
 * so the consumer enforces the contract itself with the same schema file that is registered in Schema Registry.
 */
@Component
public class CartEventParser {

    private static final String SCHEMA_RESOURCE = "/schemas/cart-event.schema.json";

    private final ObjectMapper mapper;
    private final JsonSchema schema;

    public CartEventParser(ObjectMapper mapper) {
        this.mapper = mapper;
        this.schema = loadSchema();
    }

    public CartEvent parse(String json) {
        if (json == null || json.isBlank()) {
            throw new InvalidCartEventException("empty payload");
        }
        JsonNode node;
        try {
            node = mapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new InvalidCartEventException("payload is not valid JSON: " + e.getOriginalMessage(), e);
        }
        try {
            schema.validate(node);
        } catch (Exception e) {
            throw new InvalidCartEventException("payload violates the cart-event schema: " + e.getMessage(), e);
        }
        try {
            return mapper.treeToValue(node, CartEvent.class);
        } catch (JsonProcessingException e) {
            throw new InvalidCartEventException("payload cannot be mapped to CartEvent: " + e.getOriginalMessage(), e);
        }
    }

    private static JsonSchema loadSchema() {
        try (InputStream in = CartEventParser.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(SCHEMA_RESOURCE + " not found on the classpath");
            }
            return new JsonSchema(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
