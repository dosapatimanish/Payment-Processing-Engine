package com.payment.processing.engine.settlement.service;

import java.util.UUID;

/** The bank may or may not have moved the money. Kafka delivers the command again later. */
public class BankOutcomeUnknownException extends RuntimeException {

    BankOutcomeUnknownException(UUID paymentId) {
        super("Bank outcome unknown for payment " + paymentId);
    }
}
