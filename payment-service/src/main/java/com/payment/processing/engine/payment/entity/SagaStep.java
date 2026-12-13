package com.payment.processing.engine.payment.entity;

/** The reply a payment is waiting for. */
public enum SagaStep {
    CALCULATE_FEE,
    HOLD_FUNDS,
    SETTLE_WITH_BANK,
    POST_LEDGER,
    RELEASE_HOLD
}
