package com.payment.processing.engine.events;

/** Reply from the account service. */
public record FundsHeld(Header header) implements Message {
}
