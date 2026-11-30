package org.lich.shopping.cart.con.event.v1.consumer;

/** How the message value is deserialized. */
public enum SerdeType {
    /** Confluent {@code KafkaJsonSchemaDeserializer}: schema-id framed, validated against the registered schema. */
    JSON_SCHEMA,
    /** {@code StringDeserializer}: plain JSON text, parsed and validated by the application. */
    STRING
}
