package com.payment.processing.engine.settlement.service;

import java.math.BigDecimal;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.payment.processing.engine.settlement.api.SettlementBank;

/** Stands in for a real bank; can be told to reject transfers. */
@Service
public class MockSettlementBank implements SettlementBank {

    private volatile boolean failing;

    public MockSettlementBank(@Value("${settlement.mock.fail}") boolean failing) {
        this.failing = failing;
    }

    public void setFailing(boolean failing) {
        this.failing = failing;
    }

    @Override
    public boolean settle(UUID paymentId, String payee, BigDecimal amount, String currency) {
        return !failing;
    }
}
