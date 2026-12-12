package com.payment.processing.engine.events;

/** Reply from the account service. */
public record LedgerPosted(Header header) implements Message {
}
