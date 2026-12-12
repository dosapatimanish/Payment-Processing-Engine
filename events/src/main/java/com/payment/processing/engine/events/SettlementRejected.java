package com.payment.processing.engine.events;

/** Reply from the settlement service. */
public record SettlementRejected(Header header) implements Message {
}
