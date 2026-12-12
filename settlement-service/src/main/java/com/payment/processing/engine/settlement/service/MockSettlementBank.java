package com.payment.processing.engine.settlement.service;

import java.math.BigDecimal;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Stands in for a real bank; can be told to reject transfers. */
@Service
public class MockSettlementBank {

    private static final Logger log = LoggerFactory.getLogger(MockSettlementBank.class);

    private final boolean failing;

    public MockSettlementBank(@Value("${settlement.mock.fail}") boolean failing) {
        this.failing = failing;
    }

    public boolean settle(UUID paymentId, String payee, BigDecimal amount, String currency) {
        if (failing) {
            log.warn("Bank REJECTED paymentId={} payee={} amount={} {}", paymentId, payee, amount, currency);
            return false;
        }
        log.info("Bank accepted paymentId={} payee={} amount={} {}", paymentId, payee, amount, currency);
        return true;
    }
}
