package com.payment.processing.engine.fee.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.payment.processing.engine.events.CalculateFee;
import com.payment.processing.engine.events.FeeCalculated;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.fee.dto.FeeQuote;
import com.payment.processing.engine.fee.service.PercentageFeeCalculator;

@Component
class FeeListener {

    private final PercentageFeeCalculator calculator;
    private final KafkaTemplate<Object, Object> kafka;

    FeeListener(PercentageFeeCalculator calculator, KafkaTemplate<Object, Object> kafka) {
        this.calculator = calculator;
        this.kafka = kafka;
    }

    @Bean
    static NewTopic feeCommands() {
        return TopicBuilder.name(Topics.FEE_COMMANDS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @KafkaListener(topics = Topics.FEE_COMMANDS)
    void on(CalculateFee command) {
        FeeQuote quote = calculator.calculate(command.amount(), command.currency());
        kafka.send(Topics.PAYMENT_REPLIES, command.header().paymentId().toString(),
                new FeeCalculated(command.header().next(), quote.fee(), quote.tax())).join();
    }
}
