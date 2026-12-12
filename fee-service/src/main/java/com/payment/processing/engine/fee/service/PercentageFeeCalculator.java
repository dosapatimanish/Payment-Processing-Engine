package com.payment.processing.engine.fee.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Currency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.payment.processing.engine.fee.dto.FeeQuote;

@Service
public class PercentageFeeCalculator {

    private static final Logger log = LoggerFactory.getLogger(PercentageFeeCalculator.class);

    private final BigDecimal rate;
    private final BigDecimal gstRate;

    PercentageFeeCalculator(@Value("${fee.rate}") BigDecimal rate, @Value("${fee.gst-rate}") BigDecimal gstRate) {
        this.rate = rate;
        this.gstRate = gstRate;
    }

    public FeeQuote calculate(BigDecimal amount, String currency) {
        int scale = fractionDigits(currency);
        BigDecimal fee = amount.multiply(rate).setScale(scale, RoundingMode.HALF_UP);
        BigDecimal tax = fee.multiply(gstRate).setScale(scale, RoundingMode.HALF_UP);
        log.info("Fee calculated amount={} {} fee={} tax={}", amount, currency, fee, tax);
        log.debug("Rates used rate={} gstRate={} scale={}", rate, gstRate, scale);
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
