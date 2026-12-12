package com.payment.processing.engine.events;

/** Reply from the account service. */
public record FundsRejected(Header header, String reason) implements Message {
}
