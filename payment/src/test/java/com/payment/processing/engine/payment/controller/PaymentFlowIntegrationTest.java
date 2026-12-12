package com.payment.processing.engine.payment.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import com.payment.processing.engine.TestcontainersConfiguration;
import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.dto.PaymentResponse;
import com.payment.processing.engine.payment.entity.PaymentStatus;
import com.payment.processing.engine.payment.service.PaymentService;
import com.payment.processing.engine.settlement.service.MockSettlementBank;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "spring.jpa.hibernate.ddl-auto=validate")
class PaymentFlowIntegrationTest {

    @Autowired
    PaymentService service;

    @Autowired
    MockSettlementBank bank;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    @AfterEach
    void reset() {
        bank.setFailing(false);
        jdbc.update("delete from ledger_entry");
        jdbc.update("delete from funds_hold");
        jdbc.update("delete from payment");
        jdbc.update("update account set balance = 100000, held_amount = 0");
    }

    private PaymentResponse pay(String amount) {
        return service.create(new CreatePaymentRequest("alice", "bob", new BigDecimal(amount), "INR"),
                UUID.randomUUID().toString());
    }

    private BigDecimal number(String sql) {
        return jdbc.queryForObject(sql, BigDecimal.class);
    }

    @Test
    void movesMoneyWithBalancedLedger() {
        assertThat(pay("1000").status()).isEqualTo(PaymentStatus.COMPLETED);

        assertThat(number("select balance from account where id = 'alice'")).isEqualByComparingTo("98988.20");
        assertThat(number("select balance from account where id = 'bob'")).isEqualByComparingTo("101000");
        assertThat(number("select held_amount from account where id = 'alice'")).isZero();
        assertThat(number("select sum(amount) from ledger_entry where direction = 'DEBIT'"))
                .isEqualByComparingTo(number("select sum(amount) from ledger_entry where direction = 'CREDIT'"));
    }

    @Test
    void failsOnLowBalance() {
        jdbc.update("update account set balance = 100 where id = 'alice'");

        var response = pay("100");

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
        assertThat(response.failureReason()).isEqualTo("Insufficient balance");
        assertThat(number("select balance from account where id = 'alice'")).isEqualByComparingTo("100");
    }

    @Test
    void releasesHoldWhenBankRejects() {
        bank.setFailing(true);

        assertThat(pay("1000").status()).isEqualTo(PaymentStatus.FAILED);

        assertThat(number("select held_amount from account where id = 'alice'")).isZero();
        assertThat(number("select balance from account where id = 'alice'")).isEqualByComparingTo("100000");
        assertThat(number("select count(*) from ledger_entry")).isZero();
    }

    @Test
    void racingPaymentsCannotSpendTheSameMoney() throws Exception {
        jdbc.update("update account set balance = 150 where id = 'alice'");
        var start = new CountDownLatch(1);

        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> {
                start.await();
                return pay("100").status();
            });
            var second = pool.submit(() -> {
                start.await();
                return pay("100").status();
            });
            start.countDown();

            assertThat(java.util.List.of(first.get(), second.get()))
                    .containsExactlyInAnyOrder(PaymentStatus.COMPLETED, PaymentStatus.FAILED);
        }
        assertThat(number("select balance from account where id = 'alice'")).isEqualByComparingTo("48.82");
    }
}
