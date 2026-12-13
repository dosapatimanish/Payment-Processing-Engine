package com.payment.processing.engine.account.entity;

import java.math.BigDecimal;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "funds_hold")
public class FundsHold {

    public enum Status {
        HELD,
        RELEASED,
        CONSUMED
    }

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "payment_id", nullable = false, updatable = false, unique = true)
    private UUID paymentId;

    @Column(name = "account_id", nullable = false, updatable = false, length = 64)
    private String accountId;

    @Column(nullable = false, updatable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(nullable = false, updatable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private Status status;

    protected FundsHold() {
        // required by JPA
    }

    public FundsHold(UUID paymentId, String accountId, BigDecimal amount, String currency) {
        this.paymentId = paymentId;
        this.accountId = accountId;
        this.amount = amount;
        this.currency = currency;
        this.status = Status.HELD;
    }

    /** A hold can be closed only once. */
    public void close(Status outcome) {
        if (status != Status.HELD) {
            throw new IllegalStateException("Hold " + id + " is already " + status);
        }
        status = outcome;
    }

    public Status getStatus() {
        return status;
    }

    public UUID getPaymentId() {
        return paymentId;
    }

    public String getAccountId() {
        return accountId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }
}
