package com.payment.processing.engine.fee.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

class PercentageFeeCalculatorTest {

    private final PercentageFeeCalculator calculator = new PercentageFeeCalculator(new BigDecimal("0.01"),
            new BigDecimal("0.18"));

    @Test
    void roundsHalfUpToCurrencyDigits() {
        var quote = calculator.calculate(new BigDecimal("10.50"), "INR");

        assertThat(quote.fee()).isEqualTo(new BigDecimal("0.11"));
        assertThat(quote.tax()).isEqualTo(new BigDecimal("0.02"));
    }

    @Test
    void usesNoDecimalsForYen() {
        var quote = calculator.calculate(new BigDecimal("1250"), "JPY");

        assertThat(quote.fee()).isEqualTo(new BigDecimal("13"));
        assertThat(quote.tax()).isEqualTo(new BigDecimal("2"));
    }
}
