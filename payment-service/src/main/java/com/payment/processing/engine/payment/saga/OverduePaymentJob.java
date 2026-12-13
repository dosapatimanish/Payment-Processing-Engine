package com.payment.processing.engine.payment.saga;

import java.time.Instant;

import org.slf4j.MDC;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

import com.payment.processing.engine.payment.messaging.PaymentCoordinator;
import com.payment.processing.engine.payment.repository.PaymentRepository;

/** Finds payments whose reply is overdue, so none is forgotten with money held. */
@Component
class OverduePaymentJob {

    private final PaymentRepository repository;
    private final PaymentCoordinator coordinator;
    private final TransactionOperations transaction;

    OverduePaymentJob(PaymentRepository repository, PaymentCoordinator coordinator,
            TransactionOperations transaction) {
        this.repository = repository;
        this.coordinator = coordinator;
        this.transaction = transaction;
    }

    @Scheduled(fixedDelayString = "${saga.check-interval}")
    void recoverOverdue() {
        transaction.executeWithoutResult(status -> repository.lockOverdue(Instant.now()).forEach(payment -> {
            try (var ignored = MDC.putCloseable("transactionId", payment.getTransactionId())) {
                coordinator.recover(payment);
            }
        }));
    }
}
