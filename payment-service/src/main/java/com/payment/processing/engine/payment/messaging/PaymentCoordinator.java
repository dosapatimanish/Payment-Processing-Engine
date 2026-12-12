package com.payment.processing.engine.payment.messaging;

import java.util.UUID;
import java.util.function.Consumer;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.payment.processing.engine.events.CalculateFee;
import com.payment.processing.engine.events.FeeCalculated;
import com.payment.processing.engine.events.FundsHeld;
import com.payment.processing.engine.events.FundsRejected;
import com.payment.processing.engine.events.Header;
import com.payment.processing.engine.events.HoldFunds;
import com.payment.processing.engine.events.HoldReleased;
import com.payment.processing.engine.events.LedgerPosted;
import com.payment.processing.engine.events.Message;
import com.payment.processing.engine.events.PaymentSettled;
import com.payment.processing.engine.events.PostLedger;
import com.payment.processing.engine.events.ReleaseHold;
import com.payment.processing.engine.events.SettlePayment;
import com.payment.processing.engine.events.SettlementRejected;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.entity.PaymentStatus;
import com.payment.processing.engine.payment.entity.PaymentStep;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.payment.repository.PaymentStepRepository;

/** Drives each payment: fee, hold, settle, post, complete. Sends commands and reacts to replies. */
@Component
@KafkaListener(topics = Topics.PAYMENT_REPLIES)
public class PaymentCoordinator {

    private static final Logger log = LoggerFactory.getLogger(PaymentCoordinator.class);

    private final PaymentRepository repository;
    private final KafkaTemplate<Object, Object> kafka;
    private final TransactionTemplate transaction;
    private final PaymentStepRepository steps;

    public PaymentCoordinator(PaymentRepository repository, KafkaTemplate<Object, Object> kafka,
            TransactionTemplate transaction, PaymentStepRepository steps) {
        this.repository = repository;
        this.kafka = kafka;
        this.transaction = transaction;
        this.steps = steps;
    }

    @Bean
    static NewTopic paymentReplies() {
        return TopicBuilder.name(Topics.PAYMENT_REPLIES).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    public void start(Payment payment) {
        record(payment.getId(), "INITIATED", "Payment received, asking for the fee");
        log.info("Flow started paymentId={} step=CALCULATE_FEE", payment.getId());
        send(Topics.FEE_COMMANDS, new CalculateFee(Header.first(payment.getId(), payment.getTransactionId()),
                payment.getAmount(), payment.getCurrency()));
    }

    @KafkaHandler
    void on(FeeCalculated reply) {
        whileInitiated(reply, payment -> {
            next(payment, "HOLD_FUNDS");
            record(payment.getId(), "FEE_CALCULATED", "Fee " + reply.fee() + ", tax " + reply.tax());
            Payment saved = update(payment.getId(), current -> current.applyFee(reply.fee(), reply.tax()));
            send(Topics.ACCOUNT_COMMANDS, new HoldFunds(reply.header().next(), saved.getPayer(), saved.getPayee(),
                    saved.getAmount().add(reply.fee()).add(reply.tax()), saved.getCurrency()));
        });
    }

    @KafkaHandler
    void on(FundsHeld reply) {
        whileInitiated(reply, payment -> {
            next(payment, "SETTLE_WITH_BANK");
            record(payment.getId(), "FUNDS_HELD", "Money held, sending to the bank");
            send(Topics.SETTLEMENT_COMMANDS, new SettlePayment(reply.header().next(), payment.getPayee(),
                    payment.getAmount(), payment.getCurrency()));
        });
    }

    @KafkaHandler
    void on(FundsRejected reply) {
        whileInitiated(reply, payment -> {
            record(payment.getId(), "FUNDS_REJECTED", reply.reason());
            update(payment.getId(), current -> current.fail(reply.reason()));
        });
    }

    @KafkaHandler
    void on(PaymentSettled reply) {
        whileInitiated(reply, payment -> {
            next(payment, "POST_LEDGER");
            record(payment.getId(), "BANK_ACCEPTED", "Bank accepted, posting the ledger");
            send(Topics.ACCOUNT_COMMANDS, new PostLedger(reply.header().next(), payment.getPayee(),
                    payment.getAmount(), payment.getFee(), payment.getTax()));
        });
    }

    @KafkaHandler
    void on(SettlementRejected reply) {
        whileInitiated(reply, payment -> {
            next(payment, "RELEASE_HOLD");
            record(payment.getId(), "BANK_REJECTED", "Bank rejected, releasing the hold");
            send(Topics.ACCOUNT_COMMANDS, new ReleaseHold(reply.header().next()));
        });
    }

    @KafkaHandler
    void on(LedgerPosted reply) {
        whileInitiated(reply, payment -> {
            record(payment.getId(), "LEDGER_POSTED", "Debit and credit entries written");
            update(payment.getId(), Payment::complete);
        });
    }

    // Funds are released only after a bank rejection.
    @KafkaHandler
    void on(HoldReleased reply) {
        whileInitiated(reply, payment -> {
            record(payment.getId(), "HOLD_RELEASED", "Money returned to the payer");
            update(payment.getId(), current -> current.fail("Rejected by bank"));
        });
    }

    // Replies for unknown or finished payments are ignored.
    private void whileInitiated(Message reply, Consumer<Payment> step) {
        repository.findById(reply.header().paymentId())
                .filter(payment -> payment.getStatus() == PaymentStatus.INITIATED)
                .ifPresentOrElse(step, () -> log.warn("Ignored {} paymentId={}: unknown or already finished",
                        reply.getClass().getSimpleName(), reply.header().paymentId()));
    }

    private void record(UUID paymentId, String step, String detail) {
        steps.save(new PaymentStep(paymentId, step, detail));
    }

    private void next(Payment payment, String step) {
        log.info("Flow paymentId={} step={}", payment.getId(), step);
    }

    private Payment update(UUID paymentId, Consumer<Payment> change) {
        Payment updated = transaction.execute(status -> {
            Payment current = repository.findById(paymentId).orElseThrow();
            change.accept(current);
            return current;
        });
        if (updated.getStatus() == PaymentStatus.COMPLETED) {
            record(paymentId, "COMPLETED", "Payment completed");
            log.info("Flow finished paymentId={} status=COMPLETED", paymentId);
        } else if (updated.getStatus() == PaymentStatus.FAILED) {
            record(paymentId, "FAILED", updated.getFailureReason());
            log.warn("Flow finished paymentId={} status=FAILED reason={}", paymentId, updated.getFailureReason());
        }
        return updated;
    }

    private void send(String topic, Message message) {
        kafka.send(topic, message.header().paymentId().toString(), message).join();
    }
}
