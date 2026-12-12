package com.payment.processing.engine.payment.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.entity.PaymentStatus;

public record PaymentResponse(UUID id, String transactionId, String payer, String payee, BigDecimal amount, String currency,
        PaymentStatus status, String failureReason, Instant createdAt, Instant updatedAt) {

    public static PaymentResponse from(Payment payment) {
        return new PaymentResponse(payment.getId(), payment.getTransactionId(), payment.getPayer(), payment.getPayee(), payment.getAmount(),
                payment.getCurrency(), payment.getStatus(), payment.getFailureReason(),
                payment.getCreatedAt(), payment.getUpdatedAt());
    }
}
