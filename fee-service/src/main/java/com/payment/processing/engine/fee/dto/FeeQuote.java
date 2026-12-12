package com.payment.processing.engine.fee.dto;

import java.math.BigDecimal;

/** Fee charged on a payment and the GST on that fee. */
public record FeeQuote(BigDecimal fee, BigDecimal tax) {
}
