package com.payment.processing.engine.account.entity;

import java.math.BigDecimal;

import com.payment.processing.engine.account.exception.AccountRejectedException;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "account")
public class Account {

    @Id
    private String id;

    @Column(nullable = false, updatable = false, length = 3)
    private String currency;

    @Column(nullable = false, precision = 19, scale = 4)
    private BigDecimal balance;

    @Column(name = "held_amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal heldAmount;

    @Column(name = "per_transaction_limit", nullable = false, precision = 19, scale = 4)
    private BigDecimal perTransactionLimit;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private AccountStatus status;

    protected Account() {
        // required by JPA
    }

    public void requireUsable(String paymentCurrency) {
        if (status != AccountStatus.ACTIVE) {
            throw new AccountRejectedException("Account " + id + " is not active");
        }
        if (!currency.equals(paymentCurrency)) {
            throw new AccountRejectedException("Account " + id + " does not use " + paymentCurrency);
        }
    }

    public void hold(BigDecimal total) {
        if (total.compareTo(perTransactionLimit) > 0) {
            throw new AccountRejectedException("Transaction limit exceeded");
        }
        if (total.compareTo(balance.subtract(heldAmount)) > 0) {
            throw new AccountRejectedException("Insufficient balance");
        }
        heldAmount = heldAmount.add(total);
    }

    public void release(BigDecimal total) {
        heldAmount = heldAmount.subtract(total);
    }

    /** Takes previously held money out of the account. */
    public void debitHeld(BigDecimal total) {
        heldAmount = heldAmount.subtract(total);
        balance = balance.subtract(total);
    }

    public void credit(BigDecimal amount) {
        balance = balance.add(amount);
    }

    public BigDecimal getBalance() {
        return balance;
    }

    public BigDecimal getHeldAmount() {
        return heldAmount;
    }
}
