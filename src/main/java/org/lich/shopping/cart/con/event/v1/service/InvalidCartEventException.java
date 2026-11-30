package org.lich.shopping.cart.con.event.v1.service;

/**
 * The record can never be processed (undeserializable, not valid JSON, violates the schema). Retrying cannot help,
 * so the error handler treats it as non-retryable and sends the record straight to the dead-letter topic.
 */
public class InvalidCartEventException extends RuntimeException {

    public InvalidCartEventException(String message) {
        super(message);
    }

    public InvalidCartEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
