package com.payment.processing.engine.fee.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Currency;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.payment.processing.engine.fee.api.FeeCalculator;
import com.payment.processing.engine.fee.dto.FeeQuote;

@Service
class PercentageFeeCalculator implements FeeCalculator {

    private final BigDecimal rate;
    private final BigDecimal gstRate;

    PercentageFeeCalculator(@Value("${fee.rate}") BigDecimal rate, @Value("${fee.gst-rate}") BigDecimal gstRate) {
        this.rate = rate;
        this.gstRate = gstRate;
    }

    @Override
    public FeeQuote calculate(BigDecimal amount, String currency) {
        int scale = fractionDigits(currency);
        BigDecimal fee = amount.multiply(rate).setScale(scale, RoundingMode.HALF_UP);
        BigDecimal tax = fee.multiply(gstRate).setScale(scale, RoundingMode.HALF_UP);
        return new FeeQuote(fee, tax);
    }

    // Unknown codes get 2 digits; the account check rejects them afterwards.
    private static int fractionDigits(String code) {
        return Currency.getAvailableCurrencies().stream()
                .filter(currency -> currency.getCurrencyCode().equals(code))
                .mapToInt(currency -> Math.max(0, currency.getDefaultFractionDigits()))
                .findFirst()
                .orElse(2);
    }
}
