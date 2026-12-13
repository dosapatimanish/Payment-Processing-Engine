package com.payment.processing.engine.account.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.common.Inbox;
import com.payment.processing.engine.common.Outbox;
import com.payment.processing.engine.account.exception.AccountRejectedException;
import com.payment.processing.engine.account.service.AccountService;
import com.payment.processing.engine.events.FundsHeld;
import com.payment.processing.engine.events.FundsRejected;
import com.payment.processing.engine.events.HoldFunds;
import com.payment.processing.engine.events.HoldReleased;
import com.payment.processing.engine.events.LedgerPosted;
import com.payment.processing.engine.events.Message;
import com.payment.processing.engine.events.PostLedger;
import com.payment.processing.engine.events.ReleaseHold;
import com.payment.processing.engine.events.Topics;

// The money change, the reply and the processed event id commit in one transaction.
@Component
@KafkaListener(topics = Topics.ACCOUNT_COMMANDS)
class AccountListener {

    private static final Logger log = LoggerFactory.getLogger(AccountListener.class);

    private final AccountService accounts;
    private final Inbox inbox;
    private final Outbox outbox;

    AccountListener(AccountService accounts, Inbox inbox, Outbox outbox) {
        this.accounts = accounts;
        this.inbox = inbox;
        this.outbox = outbox;
    }

    @Bean
    static NewTopic accountCommands() {
        return TopicBuilder.name(Topics.ACCOUNT_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    static NewTopic accountCommandsDeadLetters() {
        return TopicBuilder.name(Topics.deadLetter(Topics.ACCOUNT_COMMANDS)).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @KafkaHandler
    void on(HoldFunds command) {
        handle(command, () -> {
            try {
                accounts.hold(command.header().paymentId(), command.payer(), command.payee(), command.total(),
                        command.currency());
                return new FundsHeld(command.header().next());
            } catch (AccountRejectedException e) {
                log.warn("Funds rejected paymentId={} reason={}", command.header().paymentId(), e.getMessage());
                return new FundsRejected(command.header().next(), e.getMessage());
            }
        });
    }

    @KafkaHandler
    void on(PostLedger command) {
        handle(command, () -> {
            accounts.post(command.header().paymentId(), command.payee(), command.amount(), command.fee(),
                    command.tax());
            return new LedgerPosted(command.header().next());
        });
    }

    @KafkaHandler
    void on(ReleaseHold command) {
        handle(command, () -> {
            accounts.release(command.header().paymentId());
            return new HoldReleased(command.header().next());
        });
    }

    private void handle(Message command, java.util.function.Supplier<Message> work) {
        inbox.once(command, () -> {
            Message reply = work.get();
            log.debug("Replying {} paymentId={}", reply.getClass().getSimpleName(), command.header().paymentId());
            outbox.add(Topics.PAYMENT_REPLIES, reply);
        });
    }
}
