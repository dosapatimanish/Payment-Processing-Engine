package com.payment.processing.engine.payment.entity;

public enum PaymentStatus {
    INITIATED,
    COMPLETED,
    FAILED,
    /** No answer in time and not safe to decide. A person must look, unless a late reply arrives. */
    NEEDS_REVIEW
}
