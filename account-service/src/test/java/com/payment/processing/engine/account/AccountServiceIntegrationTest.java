package com.payment.processing.engine.account;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;

import com.payment.processing.engine.account.exception.AccountRejectedException;
import com.payment.processing.engine.account.service.AccountService;

// Messaging is off: this tests the money rules against the database.
@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
@SpringBootTest(properties = { "spring.jpa.hibernate.ddl-auto=validate", "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false" })
class AccountServiceIntegrationTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    AccountService accounts;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void reset() {
        jdbc.update("delete from account.ledger_entry");
        jdbc.update("delete from account.funds_hold");
        jdbc.update("update account.account set balance = 100000, held_amount = 0 where id not like 'system:%'");
        jdbc.update("update account.account set balance = 0 where id like 'system:%'");
    }

    private UUID hold(String total) {
        UUID payment = UUID.randomUUID();
        accounts.hold(payment, "alice", "bob", new BigDecimal(total), "INR");
        return payment;
    }

    private BigDecimal number(String sql) {
        return jdbc.queryForObject(sql, BigDecimal.class);
    }

    private BigDecimal alice(String column) {
        return number("select " + column + " from account.account where id = 'alice'");
    }

    @Test
    void accountCanBeAddedFromTheBrowserPageOnlyOnce() throws Exception {
        jdbc.update("delete from account.account where id = 'dave'");
        var add = post("/ui/accounts").param("id", "dave").param("currency", "INR").param("balance", "500")
                .param("perTransactionLimit", "100");

        mvc.perform(add).andExpect(status().is3xxRedirection());
        mvc.perform(add.param("balance", "999")).andExpect(status().isOk());
        mvc.perform(get("/")).andExpect(status().isOk());

        assertThat(number("select balance from account.account where id = 'dave'")).isEqualByComparingTo("500");
        jdbc.update("delete from account.account where id = 'dave'");
    }

    @Test
    void movesMoneyWithBalancedLedger() {
        UUID payment = hold("1011.80");

        accounts.post(payment, "bob", new BigDecimal("1000"), new BigDecimal("10"), new BigDecimal("1.80"));

        assertThat(alice("balance")).isEqualByComparingTo("98988.20");
        assertThat(alice("held_amount")).isZero();
        assertThat(number("select balance from account.account where id = 'system:charges:INR'"))
                .isEqualByComparingTo("10");
        assertThat(number("select balance from account.account where id = 'system:tax:INR'"))
                .isEqualByComparingTo("1.80");
        assertThat(number("select sum(amount) from account.ledger_entry where direction = 'DEBIT'"))
                .isEqualByComparingTo(
                        number("select sum(amount) from account.ledger_entry where direction = 'CREDIT'"));
    }

    @Test
    void bankAccountsCannotPayOrBePaid() {
        assertThatThrownBy(() -> accounts.hold(UUID.randomUUID(), "system:charges:INR", "bob", BigDecimal.ONE, "INR"))
                .isInstanceOf(AccountRejectedException.class);
    }

    @Test
    void releaseReturnsTheMoney() {
        accounts.release(hold("500"));

        assertThat(alice("held_amount")).isZero();
        assertThat(alice("balance")).isEqualByComparingTo("100000");
    }

    @Test
    void compensationAndPostingAreSafeToRepeat() {
        accounts.release(UUID.randomUUID());

        UUID released = hold("500");
        accounts.release(released);
        accounts.release(released);
        assertThat(alice("held_amount")).isZero();

        UUID posted = hold("101");
        accounts.post(posted, "bob", new BigDecimal("100"), BigDecimal.ONE, BigDecimal.ZERO);
        accounts.post(posted, "bob", new BigDecimal("100"), BigDecimal.ONE, BigDecimal.ZERO);
        assertThat(alice("balance")).isEqualByComparingTo("99899");
    }

    @Test
    void rejectsLowBalance() {
        jdbc.update("update account.account set balance = 100 where id = 'alice'");

        assertThatThrownBy(() -> hold("101")).isInstanceOf(AccountRejectedException.class)
                .hasMessage("Insufficient balance");
    }

    @Test
    void racingHoldsCannotSpendTheSameMoney() throws Exception {
        jdbc.update("update account.account set balance = 150 where id = 'alice'");
        var start = new CountDownLatch(1);
        int succeeded = 0;

        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> {
                start.await();
                return hold("100");
            });
            var second = pool.submit(() -> {
                start.await();
                return hold("100");
            });
            start.countDown();
            for (var result : java.util.List.of(first, second)) {
                try {
                    result.get();
                    succeeded++;
                } catch (java.util.concurrent.ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(AccountRejectedException.class);
                }
            }
        }
        assertThat(succeeded).isOne();
        assertThat(alice("held_amount")).isEqualByComparingTo("100");
    }
}
