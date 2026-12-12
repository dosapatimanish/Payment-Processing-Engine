package com.payment.processing.engine.events;

import java.math.BigDecimal;

/** Command to the settlement service. */
public record SettlePayment(Header header, String payee, BigDecimal amount, String currency) implements Message {
}
