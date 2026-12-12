package com.payment.processing.engine.account.exception;

/** The accounts cannot take part in this payment; the message says why. */
public class AccountRejectedException extends RuntimeException {

    public AccountRejectedException(String message) {
        super(message);
    }
}
