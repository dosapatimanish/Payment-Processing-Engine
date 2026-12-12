package com.payment.processing.engine.account.api;

import java.math.BigDecimal;
import java.util.UUID;

import com.payment.processing.engine.account.exception.AccountRejectedException;

/** Public API of the account module: validation, funds holds and the ledger. */
public interface AccountOperations {

    /**
     * Checks both accounts, the payer's limit and available balance, then holds {@code total}
     * (amount + fee + tax). Returns the hold id.
     *
     * @throws AccountRejectedException if a check fails
     */
    UUID hold(UUID paymentId, String payer, String payee, BigDecimal total, String currency);

    /** Releases a hold without moving money. */
    void release(UUID holdId);

    /** Consumes the hold and posts balanced entries for the payee, fee income and tax. */
    void post(UUID holdId, String payee, BigDecimal amount, BigDecimal fee, BigDecimal tax);
}
