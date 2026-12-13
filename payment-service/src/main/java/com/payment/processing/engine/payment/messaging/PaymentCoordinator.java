package com.payment.processing.engine.payment.messaging;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Consumer;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.common.Inbox;
import com.payment.processing.engine.common.Outbox;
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
import com.payment.processing.engine.payment.entity.Resolution;
import com.payment.processing.engine.payment.entity.SagaStep;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.payment.repository.PaymentStepRepository;

/**
 * The payment saga: fee, hold, settle, post, complete. Sends commands, reacts to replies and
 * decides what to do when a reply is overdue. Each step's database changes and its next
 * command commit in one transaction.
 */
@Component
@KafkaListener(topics = Topics.PAYMENT_REPLIES)
public class PaymentCoordinator {

    private static final Logger log = LoggerFactory.getLogger(PaymentCoordinator.class);

    private final PaymentRepository repository;
    private final Inbox inbox;
    private final Outbox outbox;
    private final PaymentStepRepository steps;
    private final Duration stepTimeout;
    private final int maxResends;

    public PaymentCoordinator(PaymentRepository repository, Inbox inbox, Outbox outbox,
            PaymentStepRepository steps, @Value("${saga.step-timeout}") Duration stepTimeout,
            @Value("${saga.max-resends}") int maxResends) {
        this.repository = repository;
        this.inbox = inbox;
        this.outbox = outbox;
        this.steps = steps;
        this.stepTimeout = stepTimeout;
        this.maxResends = maxResends;
    }

    @Bean
    static NewTopic paymentReplies() {
        return TopicBuilder.name(Topics.PAYMENT_REPLIES).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    static NewTopic paymentRepliesDeadLetters() {
        return TopicBuilder.name(Topics.deadLetter(Topics.PAYMENT_REPLIES)).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    /** Call inside the transaction that saves the payment. */
    public void start(Payment payment) {
        record(payment, "INITIATED", "Payment received, asking for the fee");
        advance(payment, SagaStep.CALCULATE_FEE);
    }

    /** Call inside a transaction, with the payment locked, when its deadline has passed. */
    public void recover(Payment payment) {
        SagaStep step = payment.getSagaStep();
        log.warn("No reply in time paymentId={} step={} resends={}", payment.getId(), step, payment.getResends());
        switch (step) {
            // Nothing is held yet, so the payment can simply fail.
            case CALCULATE_FEE -> {
                record(payment, "TIMED_OUT", "No fee in time");
                payment.fail("Timed out calculating the fee");
                finished(payment);
            }
            // The hold may or may not exist. Releasing is safe either way, and no money has
            // gone to the bank.
            case HOLD_FUNDS -> {
                record(payment, "TIMED_OUT", "No answer to the hold, releasing it");
                payment.failLater("Timed out holding funds");
                advance(payment, SagaStep.RELEASE_HOLD);
            }
            // The money may already have moved, so the hold is never released on silence. The
            // same step is asked for again; all three are safe to repeat.
            case SETTLE_WITH_BANK, POST_LEDGER, RELEASE_HOLD -> {
                if (payment.getResends() < maxResends) {
                    record(payment, "RETRIED", "No reply to " + step + ", sending it again");
                    payment.resent(Instant.now().plus(stepTimeout));
                    send(payment, step);
                } else {
                    record(payment, "NEEDS_REVIEW", "Gave up waiting at " + step);
                    payment.flagForReview("No reply to " + step);
                    log.error("Payment needs review paymentId={} step={}", payment.getId(), step);
                }
            }
        }
    }

    /** Call inside a transaction, for a payment under review. */
    public void resolve(Payment payment, Resolution resolution) {
        SagaStep step = payment.getSagaStep();
        if (resolution != Resolution.TRY_AGAIN && step != SagaStep.SETTLE_WITH_BANK) {
            throw new IllegalArgumentException("The bank's answer is only needed while settling");
        }
        log.warn("Reviewed paymentId={} step={} resolution={}", payment.getId(), step, resolution);
        // "No reply" no longer applies. A release keeps the reason the payment is failing.
        if (step != SagaStep.RELEASE_HOLD) {
            payment.failLater(null);
        }
        switch (resolution) {
            case TRY_AGAIN -> {
                record(payment, "REVIEWED", "Reviewer asked to try " + step + " again");
                advance(payment, step);
            }
            case BANK_PAID -> {
                record(payment, "BANK_ACCEPTED", "Reviewer confirmed the bank paid");
                advance(payment, SagaStep.POST_LEDGER);
            }
            case BANK_DID_NOT_PAY -> {
                record(payment, "BANK_REJECTED", "Reviewer confirmed the bank did not pay");
                payment.failLater("Not paid by the bank, confirmed by reviewer");
                advance(payment, SagaStep.RELEASE_HOLD);
            }
        }
    }

    @KafkaHandler
    void on(FeeCalculated reply) {
        whenWaitingFor(SagaStep.CALCULATE_FEE, reply, payment -> {
            record(payment, "FEE_CALCULATED", "Fee " + reply.fee() + ", tax " + reply.tax());
            payment.applyFee(reply.fee(), reply.tax());
            advance(payment, SagaStep.HOLD_FUNDS);
        });
    }

    @KafkaHandler
    void on(FundsHeld reply) {
        whenWaitingFor(SagaStep.HOLD_FUNDS, reply, payment -> {
            record(payment, "FUNDS_HELD", "Money held, sending to the bank");
            advance(payment, SagaStep.SETTLE_WITH_BANK);
        });
    }

    @KafkaHandler
    void on(FundsRejected reply) {
        whenWaitingFor(SagaStep.HOLD_FUNDS, reply, payment -> {
            record(payment, "FUNDS_REJECTED", reply.reason());
            payment.fail(reply.reason());
            finished(payment);
        });
    }

    @KafkaHandler
    void on(PaymentSettled reply) {
        whenWaitingFor(SagaStep.SETTLE_WITH_BANK, reply, payment -> {
            record(payment, "BANK_ACCEPTED", "Bank accepted, posting the ledger");
            advance(payment, SagaStep.POST_LEDGER);
        });
    }

    @KafkaHandler
    void on(SettlementRejected reply) {
        whenWaitingFor(SagaStep.SETTLE_WITH_BANK, reply, payment -> {
            record(payment, "BANK_REJECTED", "Bank rejected, releasing the hold");
            payment.failLater("Rejected by bank");
            advance(payment, SagaStep.RELEASE_HOLD);
        });
    }

    @KafkaHandler
    void on(LedgerPosted reply) {
        whenWaitingFor(SagaStep.POST_LEDGER, reply, payment -> {
            record(payment, "LEDGER_POSTED", "Debit and credit entries written");
            payment.complete();
            finished(payment);
        });
    }

    @KafkaHandler
    void on(HoldReleased reply) {
        whenWaitingFor(SagaStep.RELEASE_HOLD, reply, payment -> {
            record(payment, "HOLD_RELEASED", "Money returned to the payer");
            payment.fail(payment.getFailureReason());
            finished(payment);
        });
    }

    // A reply counts only for the step the payment is on, so repeats and replies that arrive
    // after the saga moved on are ignored. A late reply can still finish a payment under review.
    private void whenWaitingFor(SagaStep step, Message reply, Consumer<Payment> then) {
        inbox.once(reply, () -> repository.findById(reply.header().paymentId())
                .filter(payment -> payment.isOpen() && payment.getSagaStep() == step)
                .ifPresentOrElse(then, () -> log.warn("Ignored {} paymentId={}: not waiting for it",
                        reply.getClass().getSimpleName(), reply.header().paymentId())));
    }

    private void advance(Payment payment, SagaStep step) {
        log.info("Flow paymentId={} step={}", payment.getId(), step);
        payment.await(step, Instant.now().plus(stepTimeout));
        send(payment, step);
    }

    private void send(Payment payment, SagaStep step) {
        UUID id = payment.getId();
        Header header = Header.first(id, payment.getTransactionId());
        switch (step) {
            case CALCULATE_FEE -> outbox.add(Topics.FEE_COMMANDS,
                    new CalculateFee(header, payment.getAmount(), payment.getCurrency()));
            case HOLD_FUNDS -> outbox.add(Topics.ACCOUNT_COMMANDS, new HoldFunds(header, payment.getPayer(),
                    payment.getPayee(), payment.getAmount().add(payment.getFee()).add(payment.getTax()),
                    payment.getCurrency()));
            case SETTLE_WITH_BANK -> outbox.add(Topics.SETTLEMENT_COMMANDS,
                    new SettlePayment(header, payment.getPayee(), payment.getAmount(), payment.getCurrency()));
            case POST_LEDGER -> outbox.add(Topics.ACCOUNT_COMMANDS, new PostLedger(header, payment.getPayee(),
                    payment.getAmount(), payment.getFee(), payment.getTax()));
            case RELEASE_HOLD -> outbox.add(Topics.ACCOUNT_COMMANDS, new ReleaseHold(header));
        }
    }

    private void record(Payment payment, String step, String detail) {
        steps.save(new PaymentStep(payment.getId(), step, detail));
    }

    private void finished(Payment payment) {
        if (payment.getStatus() == PaymentStatus.COMPLETED) {
            record(payment, "COMPLETED", "Payment completed");
            log.info("Flow finished paymentId={} status=COMPLETED", payment.getId());
        } else {
            record(payment, "FAILED", payment.getFailureReason());
            log.warn("Flow finished paymentId={} status=FAILED reason={}", payment.getId(),
                    payment.getFailureReason());
        }
    }
}
