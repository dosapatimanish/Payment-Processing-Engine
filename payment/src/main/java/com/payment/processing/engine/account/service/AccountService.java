package com.payment.processing.engine.account.service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.payment.processing.engine.account.api.AccountOperations;
import com.payment.processing.engine.account.exception.AccountRejectedException;
import com.payment.processing.engine.account.entity.Account;
import com.payment.processing.engine.account.entity.FundsHold;
import com.payment.processing.engine.account.entity.LedgerEntry;
import com.payment.processing.engine.account.entity.LedgerEntry.Direction;
import com.payment.processing.engine.account.repository.AccountRepository;
import com.payment.processing.engine.account.repository.FundsHoldRepository;
import com.payment.processing.engine.account.repository.LedgerEntryRepository;

@Service
@Transactional
class AccountService implements AccountOperations {

    static final String FEE_INCOME = "system:fee-income";
    static final String GST = "system:gst";

    private final AccountRepository accounts;
    private final FundsHoldRepository holds;
    private final LedgerEntryRepository ledger;

    AccountService(AccountRepository accounts, FundsHoldRepository holds, LedgerEntryRepository ledger) {
        this.accounts = accounts;
        this.holds = holds;
        this.ledger = ledger;
    }

    @Override
    public UUID hold(UUID paymentId, String payer, String payee, BigDecimal total, String currency) {
        if (payer.equals(payee)) {
            throw new AccountRejectedException("Payer and payee must differ");
        }
        accounts.findById(payee).orElseThrow(() -> notFound(payee)).requireUsable(currency);
        Account source = lock(payer);
        source.requireUsable(currency);
        source.hold(total);
        return holds.save(new FundsHold(paymentId, payer, total, currency)).getId();
    }

    @Override
    public void release(UUID holdId) {
        FundsHold hold = lockHold(holdId);
        hold.close(FundsHold.Status.RELEASED);
        lock(hold.getAccountId()).release(hold.getAmount());
    }

    @Override
    public void post(UUID holdId, String payee, BigDecimal amount, BigDecimal fee, BigDecimal tax) {
        FundsHold hold = lockHold(holdId);
        BigDecimal total = amount.add(fee).add(tax);
        if (total.compareTo(hold.getAmount()) != 0) {
            throw new IllegalStateException("Posting does not match hold " + holdId);
        }
        hold.close(FundsHold.Status.CONSUMED);

        // Always lock in id order, so opposite payments cannot deadlock.
        Map<String, Account> locked = new HashMap<>();
        Stream.of(hold.getAccountId(), payee).sorted().forEach(id -> locked.put(id, lock(id)));
        locked.get(hold.getAccountId()).debitHeld(total);
        locked.get(payee).credit(amount);

        entry(hold, hold.getAccountId(), Direction.DEBIT, total);
        entry(hold, payee, Direction.CREDIT, amount);
        entry(hold, FEE_INCOME, Direction.CREDIT, fee);
        entry(hold, GST, Direction.CREDIT, tax);
    }

    private void entry(FundsHold hold, String accountId, Direction direction, BigDecimal amount) {
        if (amount.signum() > 0) {
            ledger.save(new LedgerEntry(hold.getPaymentId(), accountId, direction, amount, hold.getCurrency()));
        }
    }

    private Account lock(String id) {
        return accounts.lockById(id).orElseThrow(() -> notFound(id));
    }

    private FundsHold lockHold(UUID id) {
        return holds.lockById(id).orElseThrow(() -> new IllegalStateException("Unknown hold " + id));
    }

    private static AccountRejectedException notFound(String id) {
        return new AccountRejectedException("Account " + id + " not found");
    }
}
