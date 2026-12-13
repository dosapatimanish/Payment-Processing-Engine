package com.payment.processing.engine.common;

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.ExponentialBackOff;

import com.payment.processing.engine.events.Topics;

/** Outbox, inbox and error handling. Each service creates the two tables in its own schema. */
@AutoConfiguration
@EnableScheduling
public class MessagingAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(MessagingAutoConfiguration.class);

    @Bean
    Outbox outbox(JdbcTemplate jdbc, @Value("${spring.flyway.default-schema}") String schema) {
        return new Outbox(jdbc, schema);
    }

    @Bean
    Inbox inbox(JdbcTemplate jdbc, TransactionTemplate transaction,
            @Value("${spring.flyway.default-schema}") String schema) {
        return new Inbox(jdbc, transaction, schema);
    }

    @Bean
    OutboxPublisher outboxPublisher(Outbox outbox, KafkaTemplate<Object, Object> kafka,
            TransactionTemplate transaction) {
        return new OutboxPublisher(outbox, kafka, transaction);
    }

    /**
     * A failed message is retried after 1, 2, 4, 8 and then every 10 seconds for about a minute,
     * then moved to the dead-letter topic. Messages that can never succeed move there at once.
     */
    @Bean
    CommonErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> kafka) {
        // A message that could not be read is still raw bytes and must be forwarded as it is.
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(kafka.getProducerFactory(),
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)));
        templates.put(Object.class, kafka);
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, error) -> new TopicPartition(Topics.deadLetter(record.topic()), record.partition()));

        var backOff = new ExponentialBackOff(1_000, 2);
        backOff.setMaxInterval(10_000);
        backOff.setMaxElapsedTime(60_000);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        // Broken business rules: trying again cannot help.
        handler.addNotRetryableExceptions(IllegalStateException.class, IllegalArgumentException.class);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception error, int attempt) {
                log.warn("Attempt {} failed topic={} paymentId={} offset={}", attempt, record.topic(), record.key(),
                        record.offset());
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception error) {
                log.error("Moved to {} paymentId={} offset={}", Topics.deadLetter(record.topic()), record.key(),
                        record.offset());
            }
        });
        return handler;
    }
}
