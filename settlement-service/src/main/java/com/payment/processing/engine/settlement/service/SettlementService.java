package com.payment.processing.engine.settlement.service;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;

import com.payment.processing.engine.settlement.service.BankGateway.Outcome;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;

/** Sends a payment to the bank and only reports what the bank actually said. */
@Service
public class SettlementService {

    private static final Logger log = LoggerFactory.getLogger(SettlementService.class);

    private final BankGateway bank;

    SettlementService(BankGateway bank) {
        this.bank = bank;
    }

    /**
     * True if the bank accepted, false if it rejected. A timeout or error says nothing about
     * the money, so the bank is asked; if it cannot say, this throws and nothing is decided.
     */
    public boolean settle(UUID paymentId, String payee, BigDecimal amount, String currency) {
        Optional<Outcome> outcome;
        try {
            outcome = bank.transfer(paymentId, payee, amount, currency);
        } catch (RestClientException | CallNotPermittedException e) {
            log.warn("Transfer outcome unknown paymentId={}, asking the bank: {}", paymentId, e.toString());
            outcome = ask(paymentId);
        }
        Outcome known = outcome.orElseThrow(() -> new BankOutcomeUnknownException(paymentId));
        log.info("Bank {} paymentId={} payee={} amount={} {}", known, paymentId, payee, amount, currency);
        return known == Outcome.ACCEPTED;
    }

    private Optional<Outcome> ask(UUID paymentId) {
        try {
            return bank.status(paymentId);
        } catch (RestClientException | CallNotPermittedException e) {
            log.warn("Status lookup failed paymentId={}: {}", paymentId, e.toString());
            return Optional.empty();
        }
    }
}
