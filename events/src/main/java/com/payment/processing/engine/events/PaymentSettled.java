package com.payment.processing.engine.events;

/** Reply from the settlement service. */
public record PaymentSettled(Header header) implements Message {
}
