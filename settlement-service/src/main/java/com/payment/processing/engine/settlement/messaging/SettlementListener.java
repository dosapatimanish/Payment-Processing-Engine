package com.payment.processing.engine.settlement.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.common.Inbox;
import com.payment.processing.engine.common.Outbox;
import com.payment.processing.engine.events.Message;
import com.payment.processing.engine.events.PaymentSettled;
import com.payment.processing.engine.events.SettlePayment;
import com.payment.processing.engine.events.SettlementRejected;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.settlement.service.SettlementService;

@Component
class SettlementListener {

    private final SettlementService settlement;
    private final Inbox inbox;
    private final Outbox outbox;

    SettlementListener(SettlementService settlement, Inbox inbox, Outbox outbox) {
        this.settlement = settlement;
        this.inbox = inbox;
        this.outbox = outbox;
    }

    @Bean
    static NewTopic settlementCommands() {
        return TopicBuilder.name(Topics.SETTLEMENT_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    static NewTopic settlementCommandsDeadLetters() {
        return TopicBuilder.name(Topics.deadLetter(Topics.SETTLEMENT_COMMANDS)).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @KafkaListener(topics = Topics.SETTLEMENT_COMMANDS)
    void on(SettlePayment command) {
        // A crash after the bank call but before the commit calls the bank again, with the same
        // reference. An unknown outcome throws, so nothing commits and Kafka delivers it again.
        inbox.once(command, () -> {
            boolean accepted = settlement.settle(command.header().paymentId(), command.payee(), command.amount(),
                    command.currency());
            Message reply = accepted ? new PaymentSettled(command.header().next())
                    : new SettlementRejected(command.header().next());
            outbox.add(Topics.PAYMENT_REPLIES, reply);
        });
    }
}
