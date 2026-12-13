package com.payment.processing.engine.account;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

import com.payment.processing.engine.events.FundsHeld;
import com.payment.processing.engine.events.Header;
import com.payment.processing.engine.events.HoldFunds;
import com.payment.processing.engine.events.PostLedger;
import com.payment.processing.engine.events.Topics;

import tools.jackson.databind.json.JsonMapper;

// Redelivery, a Kafka outage and bad messages, against a real broker and database.
@Import({ TestcontainersConfiguration.class, ReliableMessagingTest.Broker.class })
@SpringBootTest
class ReliableMessagingTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Broker {
        @Bean
        @ServiceConnection
        KafkaContainer kafkaContainer() {
            return new KafkaContainer("apache/kafka:4.1.1");
        }
    }

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    @Autowired
    KafkaContainer broker;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void reset() {
        jdbc.update("delete from account.ledger_entry");
        jdbc.update("delete from account.funds_hold");
        jdbc.update("delete from account.outbox");
        jdbc.update("update account.account set balance = 100000, held_amount = 0 where id not like 'system:%'");
        jdbc.update("update account.account set balance = 0 where id like 'system:%'");
    }

    private static HoldFunds hold(UUID payment, String total) {
        return new HoldFunds(Header.first(payment, "TXN-TEST"), "alice", "bob", new BigDecimal(total), "INR");
    }

    // One key for everything, so the commands are handled in the order sent.
    private void send(Object command) {
        kafka.send(Topics.ACCOUNT_COMMANDS, "same-partition", command).join();
    }

    @Test
    void redeliveredCommandsMoveMoneyOnce() throws Exception {
        UUID payment = UUID.randomUUID();
        var hold = hold(payment, "101");
        var post = new PostLedger(Header.first(payment, "TXN-TEST"), "bob", new BigDecimal("100"), BigDecimal.ONE,
                BigDecimal.ZERO);

        send(hold);
        send(hold);
        send(post);
        send(post);
        // Handled after the repeats, so its reply shows they are done with.
        send(hold(UUID.randomUUID(), "1"));

        await(() -> sentReplies() == 3);
        assertThat(number("select balance from account.account where id = 'alice'")).isEqualByComparingTo("99899");
        assertThat(number("select balance from account.account where id = 'bob'")).isEqualByComparingTo("100100");
        assertThat(number("select held_amount from account.account where id = 'alice'")).isEqualByComparingTo("1");
    }

    @Test
    void rejectionIsRepliedTo() throws Exception {
        send(hold(UUID.randomUUID(), "999999"));

        await(() -> sentReplies() == 1);
        assertThat(jdbc.queryForObject("select message_type from account.outbox", String.class))
                .isEqualTo("FundsRejected");
    }

    @Test
    void replyWaitsOutAKafkaOutage() throws Exception {
        var reply = new FundsHeld(Header.first(UUID.randomUUID(), "TXN-TEST"));
        var docker = broker.getDockerClient();
        docker.pauseContainerCmd(broker.getContainerId()).exec();
        try {
            jdbc.update("insert into account.outbox (event_id, topic, message_type, payload) values (?, ?, ?, ?)",
                    reply.header().eventId(), Topics.PAYMENT_REPLIES, "FundsHeld",
                    JsonMapper.builder().build().writeValueAsString(reply));
            Thread.sleep(2_000);
            assertThat(sentReplies()).isZero();
        } finally {
            docker.unpauseContainerCmd(broker.getContainerId()).exec();
        }

        await(() -> sentReplies() == 1);
    }

    @Test
    void badMessagesGoToTheDeadLetterTopic() throws Exception {
        // Posting a payment that was never held can never succeed.
        var orphan = new PostLedger(Header.first(UUID.randomUUID(), "TXN-TEST"), "bob", BigDecimal.ONE,
                BigDecimal.ZERO, BigDecimal.ZERO);
        var text = new KafkaTemplate<>(kafka.getProducerFactory(),
                Map.of(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG.replace("deserializer", "serializer"),
                        StringSerializer.class));

        send(orphan);
        text.send(Topics.ACCOUNT_COMMANDS, "same-partition", "not json").join();

        var consumers = new DefaultKafkaConsumerFactory<String, String>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers(),
                        ConsumerConfig.GROUP_ID_CONFIG, "dlt-check",
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
                new StringDeserializer(), new StringDeserializer());
        var values = new ArrayList<String>();
        try (var consumer = consumers.createConsumer()) {
            consumer.subscribe(List.of(Topics.deadLetter(Topics.ACCOUNT_COMMANDS)));
            await(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> values.add(record.value()));
                return values.size() == 2;
            });
        }
        assertThat(values).contains("not json");
    }

    private int sentReplies() {
        return jdbc.queryForObject("select count(*) from account.outbox where sent_at is not null", Integer.class);
    }

    private BigDecimal number(String sql) {
        return jdbc.queryForObject(sql, BigDecimal.class);
    }

    private static void await(Supplier<Boolean> done) throws InterruptedException {
        for (int attempt = 0; attempt < 300; attempt++) {
            if (done.get()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Timed out");
    }
}
