package com.payment.processing.engine.fee.api;

import java.math.BigDecimal;

import com.payment.processing.engine.fee.dto.FeeQuote;

/** Public API of the fee module. */
public interface FeeCalculator {

    FeeQuote calculate(BigDecimal amount, String currency);
}
