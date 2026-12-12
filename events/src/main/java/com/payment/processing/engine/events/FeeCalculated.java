package com.payment.processing.engine.events;

import java.math.BigDecimal;

/** Reply from the fee service. */
public record FeeCalculated(Header header, BigDecimal fee, BigDecimal tax) implements Message {
}
