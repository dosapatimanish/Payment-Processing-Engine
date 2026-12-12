package com.payment.processing.engine.settlement.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.events.Message;
import com.payment.processing.engine.events.PaymentSettled;
import com.payment.processing.engine.events.SettlePayment;
import com.payment.processing.engine.events.SettlementRejected;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.settlement.service.MockSettlementBank;

@Component
class SettlementListener {

    private final MockSettlementBank bank;
    private final KafkaTemplate<Object, Object> kafka;

    SettlementListener(MockSettlementBank bank, KafkaTemplate<Object, Object> kafka) {
        this.bank = bank;
        this.kafka = kafka;
    }

    @Bean
    static NewTopic settlementCommands() {
        return TopicBuilder.name(Topics.SETTLEMENT_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @KafkaListener(topics = Topics.SETTLEMENT_COMMANDS)
    void on(SettlePayment command) {
        boolean accepted = bank.settle(command.header().paymentId(), command.payee(), command.amount(),
                command.currency());
        Message reply = accepted ? new PaymentSettled(command.header().next())
                : new SettlementRejected(command.header().next());
        kafka.send(Topics.PAYMENT_REPLIES, command.header().paymentId().toString(), reply).join();
    }
}
