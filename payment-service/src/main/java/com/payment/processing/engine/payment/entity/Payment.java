package com.payment.processing.engine.payment.entity;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "payment")
public class Payment {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false, updatable = false, length = 64)
    private String payer;

    @Column(nullable = false, updatable = false, length = 64)
    private String payee;

    @Column(nullable = false, updatable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(nullable = false, updatable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private PaymentStatus status;

    @Column(name = "transaction_id", nullable = false, updatable = false, unique = true, length = 64)
    private String transactionId;

    @Column(name = "idempotency_key", nullable = false, updatable = false, unique = true)
    private String idempotencyKey;

    @Column(precision = 19, scale = 4)
    private BigDecimal fee;

    @Column(precision = 19, scale = 4)
    private BigDecimal tax;

    @Column(name = "failure_reason")
    private String failureReason;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Payment() {
        // required by JPA
    }

    public Payment(String payer, String payee, BigDecimal amount, String currency, String idempotencyKey,
            String transactionId) {
        this.payer = payer;
        this.payee = payee;
        this.amount = amount;
        this.currency = currency;
        this.idempotencyKey = idempotencyKey;
        this.transactionId = transactionId;
        this.status = PaymentStatus.INITIATED;
    }

    public void applyFee(BigDecimal fee, BigDecimal tax) {
        this.fee = fee;
        this.tax = tax;
    }

    public BigDecimal getFee() {
        return fee;
    }

    public BigDecimal getTax() {
        return tax;
    }

    public void complete() {
        leaveInitiated(PaymentStatus.COMPLETED);
    }

    public void fail(String reason) {
        leaveInitiated(PaymentStatus.FAILED);
        failureReason = reason;
    }

    // COMPLETED and FAILED are final.
    private void leaveInitiated(PaymentStatus next) {
        if (status != PaymentStatus.INITIATED) {
            throw new IllegalStateException("Payment " + id + " cannot go from " + status + " to " + next);
        }
        status = next;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public UUID getId() {
        return id;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public String getPayer() {
        return payer;
    }

    public String getPayee() {
        return payee;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
