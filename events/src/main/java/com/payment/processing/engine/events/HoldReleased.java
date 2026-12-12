package com.payment.processing.engine.events;

/** Reply from the account service. */
public record HoldReleased(Header header) implements Message {
}
