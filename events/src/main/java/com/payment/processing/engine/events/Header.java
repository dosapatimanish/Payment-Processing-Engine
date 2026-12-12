package com.payment.processing.engine.events;

import java.util.UUID;

/** Carried by every message. {@code version} is the version of the message format. */
public record Header(UUID eventId, UUID paymentId, int version, String transactionId) {

    public static final int VERSION = 1;

    public static Header first(UUID paymentId, String transactionId) {
        return new Header(UUID.randomUUID(), paymentId, VERSION, transactionId);
    }

    /** Header for a follow-up message about the same payment. */
    public Header next() {
        return first(paymentId, transactionId);
    }
}
