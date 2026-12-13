package com.payment.processing.engine.fee.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.common.Inbox;
import com.payment.processing.engine.common.Outbox;
import com.payment.processing.engine.events.CalculateFee;
import com.payment.processing.engine.events.FeeCalculated;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.fee.dto.FeeQuote;
import com.payment.processing.engine.fee.service.PercentageFeeCalculator;

@Component
class FeeListener {

    private final PercentageFeeCalculator calculator;
    private final Inbox inbox;
    private final Outbox outbox;

    FeeListener(PercentageFeeCalculator calculator, Inbox inbox, Outbox outbox) {
        this.calculator = calculator;
        this.inbox = inbox;
        this.outbox = outbox;
    }

    @Bean
    static NewTopic feeCommands() {
        return TopicBuilder.name(Topics.FEE_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    static NewTopic feeCommandsDeadLetters() {
        return TopicBuilder.name(Topics.deadLetter(Topics.FEE_COMMANDS)).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @KafkaListener(topics = Topics.FEE_COMMANDS)
    void on(CalculateFee command) {
        inbox.once(command, () -> {
            FeeQuote quote = calculator.calculate(command.amount(), command.currency());
            outbox.add(Topics.PAYMENT_REPLIES,
                    new FeeCalculated(command.header().next(), quote.fee(), quote.tax()));
        });
    }
}
