package com.payment.processing.engine.events;

import java.math.BigDecimal;

/** Command to the fee service. */
public record CalculateFee(Header header, BigDecimal amount, String currency) implements Message {
}
