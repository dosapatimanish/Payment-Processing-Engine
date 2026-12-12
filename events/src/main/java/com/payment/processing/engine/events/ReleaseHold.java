package com.payment.processing.engine.events;

/** Command to the account service. */
public record ReleaseHold(Header header) implements Message {
}
