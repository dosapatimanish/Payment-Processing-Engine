package com.payment.processing.engine.payment.entity;

/** What a reviewer decides about a payment under review. */
public enum Resolution {
    TRY_AGAIN,
    BANK_PAID,
    BANK_DID_NOT_PAY
}
