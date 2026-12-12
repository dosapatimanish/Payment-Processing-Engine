package com.payment.processing.engine.account.entity;

import java.math.BigDecimal;

import org.springframework.data.domain.Persistable;

import com.payment.processing.engine.account.exception.AccountRejectedException;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;

@Entity
@Table(name = "account")
public class Account implements Persistable<String> {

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

    // The id is chosen by the caller, so JPA must be told when to insert rather than update.
    @Transient
    private boolean isNew;

    protected Account() {
        // required by JPA
    }

    public Account(String id, String currency, BigDecimal balance, BigDecimal perTransactionLimit) {
        this.id = id;
        this.currency = currency;
        this.balance = balance;
        this.heldAmount = BigDecimal.ZERO;
        this.perTransactionLimit = perTransactionLimit;
        this.status = AccountStatus.ACTIVE;
        this.isNew = true;
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public boolean isNew() {
        return isNew;
    }

    public String getCurrency() {
        return currency;
    }

    public BigDecimal getBalance() {
        return balance;
    }

    public BigDecimal getHeldAmount() {
        return heldAmount;
    }

    public BigDecimal getPerTransactionLimit() {
        return perTransactionLimit;
    }

    public AccountStatus getStatus() {
        return status;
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
}
