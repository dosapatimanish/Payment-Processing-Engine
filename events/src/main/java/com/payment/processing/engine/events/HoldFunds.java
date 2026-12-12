package com.payment.processing.engine.events;

import java.math.BigDecimal;

/** Command to the account service. */
public record HoldFunds(Header header, String payer, String payee, BigDecimal total, String currency) implements Message {
}
