package com.payment.processing.engine.events;

/** Messages are keyed by payment id, so one payment's messages stay in order. */
public final class Topics {

    public static final String FEE_COMMANDS = "fee-commands";
    public static final String ACCOUNT_COMMANDS = "account-commands";
    public static final String SETTLEMENT_COMMANDS = "settlement-commands";
    public static final String PAYMENT_REPLIES = "payment-replies";
    public static final int PARTITIONS = 3;

    /** Where messages that could not be handled end up. */
    public static String deadLetter(String topic) {
        return topic + "-dlt";
    }

    private Topics() {
    }
}
