package com.payment.processing.engine.events;

import java.math.BigDecimal;

/** Command to the account service. */
public record PostLedger(Header header, String payee, BigDecimal amount, BigDecimal fee, BigDecimal tax) implements Message {
}
