package com.payment.processing.engine.account.service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.payment.processing.engine.account.dto.CreateAccountRequest;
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
public class AccountService {

    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    // The bank's own accounts are named with these plus the currency, e.g. system:tax:INR.
    static final String SYSTEM = "system:";
    static final String CHARGES = SYSTEM + "charges:";
    static final String TAX = SYSTEM + "tax:";

    private final AccountRepository accounts;
    private final FundsHoldRepository holds;
    private final LedgerEntryRepository ledger;

    AccountService(AccountRepository accounts, FundsHoldRepository holds, LedgerEntryRepository ledger) {
        this.accounts = accounts;
        this.holds = holds;
        this.ledger = ledger;
    }

    /** Throws DataIntegrityViolationException if the id is taken. */
    public void create(CreateAccountRequest request) {
        accounts.saveAndFlush(new Account(request.id(), request.currency(), request.balance(),
                request.perTransactionLimit()));
        log.info("Account created id={} {} balance={} limit={}", request.id(), request.currency(),
                request.balance(), request.perTransactionLimit());
    }

    @Transactional(readOnly = true)
    public List<Account> list() {
        return accounts.findAll(Sort.by("id"));
    }

    // A rejection happens before anything is changed, and the caller still has a reply to save.
    @Transactional(noRollbackFor = AccountRejectedException.class)
    public void hold(UUID paymentId, String payer, String payee, BigDecimal total, String currency) {
        log.debug("Checking paymentId={} payer={} payee={} total={} {}", paymentId, payer, payee, total, currency);
        if (payer.startsWith(SYSTEM) || payee.startsWith(SYSTEM)) {
            throw new AccountRejectedException("The bank's own accounts cannot be used in a payment");
        }
        if (payer.equals(payee)) {
            throw new AccountRejectedException("Payer and payee must differ");
        }
        accounts.findById(payee).orElseThrow(() -> notFound(payee)).requireUsable(currency);
        Account source = lock(payer);
        source.requireUsable(currency);
        source.hold(total);
        holds.save(new FundsHold(paymentId, payer, total, currency));
        log.info("Funds held paymentId={} account={} total={} {}", paymentId, payer, total, currency);
    }

    public void release(UUID paymentId) {
        // Safe to repeat, and safe if the hold was never made.
        FundsHold hold = holds.lockByPaymentId(paymentId).orElse(null);
        if (hold == null || hold.getStatus() == FundsHold.Status.RELEASED) {
            log.info("Nothing to release paymentId={}", paymentId);
            return;
        }
        hold.close(FundsHold.Status.RELEASED);
        lock(hold.getAccountId()).release(hold.getAmount());
        log.info("Hold released paymentId={} account={} amount={}", paymentId, hold.getAccountId(), hold.getAmount());
    }

    public void post(UUID paymentId, String payee, BigDecimal amount, BigDecimal fee, BigDecimal tax) {
        FundsHold hold = lockHold(paymentId);
        if (hold.getStatus() == FundsHold.Status.CONSUMED) {
            log.info("Ledger already posted paymentId={}", paymentId);
            return;
        }
        BigDecimal total = amount.add(fee).add(tax);
        if (total.compareTo(hold.getAmount()) != 0) {
            throw new IllegalStateException("Posting does not match the hold for payment " + paymentId);
        }
        hold.close(FundsHold.Status.CONSUMED);

        // Always lock in id order, so opposite payments cannot deadlock.
        Map<String, Account> locked = new HashMap<>();
        String charges = CHARGES + hold.getCurrency();
        String taxes = TAX + hold.getCurrency();
        accounts.openIfMissing(charges, hold.getCurrency());
        accounts.openIfMissing(taxes, hold.getCurrency());
        Stream.of(hold.getAccountId(), payee, charges, taxes).sorted().forEach(id -> locked.put(id, lock(id)));
        locked.get(hold.getAccountId()).debitHeld(total);
        locked.get(payee).credit(amount);
        locked.get(charges).credit(fee);
        locked.get(taxes).credit(tax);

        entry(hold, hold.getAccountId(), Direction.DEBIT, total);
        entry(hold, payee, Direction.CREDIT, amount);
        entry(hold, charges, Direction.CREDIT, fee);
        entry(hold, taxes, Direction.CREDIT, tax);
        log.info("Ledger posted paymentId={} debit={} credit={} amount={} fee={} tax={}", paymentId,
                hold.getAccountId(), payee, amount, fee, tax);
    }

    private void entry(FundsHold hold, String accountId, Direction direction, BigDecimal amount) {
        if (amount.signum() > 0) {
            log.debug("Ledger entry {} account={} amount={}", direction, accountId, amount);
            ledger.save(new LedgerEntry(hold.getPaymentId(), accountId, direction, amount, hold.getCurrency()));
        }
    }

    private Account lock(String id) {
        log.debug("Locking account={}", id);
        return accounts.lockById(id).orElseThrow(() -> notFound(id));
    }

    private FundsHold lockHold(UUID paymentId) {
        return holds.lockByPaymentId(paymentId)
                .orElseThrow(() -> new IllegalStateException("No hold for payment " + paymentId));
    }

    private static AccountRejectedException notFound(String id) {
        return new AccountRejectedException("Account " + id + " not found");
    }
}
