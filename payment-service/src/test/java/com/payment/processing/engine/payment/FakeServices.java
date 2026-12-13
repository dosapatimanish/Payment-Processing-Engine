package com.payment.processing.engine.payment;

import java.math.BigDecimal;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.boot.test.context.TestComponent;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

import com.payment.processing.engine.events.CalculateFee;
import com.payment.processing.engine.events.FeeCalculated;
import com.payment.processing.engine.events.FundsHeld;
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

/**
 * Answers for the other three services. Payments to "rejected" are refused by the bank. An
 * amount of 13 gets no fee, payee "silent-hold" no answer to the hold, "silent-bank" none
 * from the bank, and "slow-bank" none the first time.
 */
@TestComponent
@KafkaListener(groupId = "fakes",
        topics = { Topics.FEE_COMMANDS, Topics.ACCOUNT_COMMANDS, Topics.SETTLEMENT_COMMANDS })
public class FakeServices {

    private final KafkaTemplate<Object, Object> kafka;
    private final Set<UUID> askedOnce = ConcurrentHashMap.newKeySet();

    FakeServices(KafkaTemplate<Object, Object> kafka) {
        this.kafka = kafka;
    }

    @KafkaHandler
    void on(CalculateFee command) {
        if (command.amount().compareTo(new BigDecimal("13")) == 0) {
            return;
        }
        reply(new FeeCalculated(command.header().next(), BigDecimal.ONE, BigDecimal.ZERO));
    }

    @KafkaHandler
    void on(HoldFunds command) {
        if (command.payee().equals("silent-hold")) {
            return;
        }
        reply(new FundsHeld(command.header().next()));
    }

    @KafkaHandler
    void on(SettlePayment command) {
        if (command.payee().equals("silent-bank")
                || command.payee().equals("slow-bank") && askedOnce.add(command.header().paymentId())) {
            return;
        }
        reply(command.payee().equals("rejected") ? new SettlementRejected(command.header().next())
                : new PaymentSettled(command.header().next()));
    }

    @KafkaHandler
    void on(PostLedger command) {
        reply(new LedgerPosted(command.header().next()));
    }

    @KafkaHandler
    void on(ReleaseHold command) {
        reply(new HoldReleased(command.header().next()));
    }

    private void reply(Message message) {
        kafka.send(Topics.PAYMENT_REPLIES, message.header().paymentId().toString(), message);
    }
}
