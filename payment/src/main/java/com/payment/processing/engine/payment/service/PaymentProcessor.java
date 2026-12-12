package com.payment.processing.engine.payment.service;

import java.util.UUID;
import java.util.function.Consumer;

import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.payment.processing.engine.account.api.AccountOperations;
import com.payment.processing.engine.account.exception.AccountRejectedException;
import com.payment.processing.engine.fee.api.FeeCalculator;
import com.payment.processing.engine.fee.dto.FeeQuote;
import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.settlement.api.SettlementBank;

/** Runs a new payment: fee, hold, settle, post, complete. */
@Component
public class PaymentProcessor {

    private final PaymentRepository repository;
    private final FeeCalculator fees;
    private final AccountOperations accounts;
    private final SettlementBank bank;
    private final TransactionTemplate transaction;

    public PaymentProcessor(PaymentRepository repository, FeeCalculator fees, AccountOperations accounts,
            SettlementBank bank, TransactionTemplate transaction) {
        this.repository = repository;
        this.fees = fees;
        this.accounts = accounts;
        this.bank = bank;
        this.transaction = transaction;
    }

    public Payment process(Payment payment) {
        FeeQuote quote = fees.calculate(payment.getAmount(), payment.getCurrency());
        UUID holdId;
        try {
            holdId = accounts.hold(payment.getId(), payment.getPayer(), payment.getPayee(),
                    payment.getAmount().add(quote.fee()).add(quote.tax()), payment.getCurrency());
        } catch (AccountRejectedException e) {
            return update(payment.getId(), current -> current.fail(e.getMessage()));
        }
        // The bank is called outside any transaction, so no account stays locked while it answers.
        if (!bank.settle(payment.getId(), payment.getPayee(), payment.getAmount(), payment.getCurrency())) {
            return update(payment.getId(), current -> {
                accounts.release(holdId);
                current.fail("Rejected by bank");
            });
        }
        return update(payment.getId(), current -> {
            accounts.post(holdId, current.getPayee(), current.getAmount(), quote.fee(), quote.tax());
            current.complete();
        });
    }

    // Money movement and the status change commit together.
    private Payment update(UUID paymentId, Consumer<Payment> change) {
        return transaction.execute(status -> {
            Payment current = repository.findById(paymentId).orElseThrow();
            change.accept(current);
            return repository.saveAndFlush(current);
        });
    }
}
