package com.payment.processing.engine.common;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Sends the outbox to Kafka. A row is marked sent only after Kafka confirms it, so a crash in
 * between sends it again: delivery is at least once, and receivers drop repeats with {@link Inbox}.
 */
class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH = 50;

    private final Outbox outbox;
    private final KafkaTemplate<Object, Object> kafka;
    private final TransactionOperations transaction;

    OutboxPublisher(Outbox outbox, KafkaTemplate<Object, Object> kafka, TransactionOperations transaction) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.transaction = transaction;
    }

    @Scheduled(fixedDelayString = "${messaging.outbox.delay-ms:200}")
    void publish() {
        transaction.executeWithoutResult(status -> {
            var rows = outbox.lockUnsent(BATCH);
            // Silent when there is nothing to send, as this runs several times a second.
            if (!rows.isEmpty()) {
                log.info("Publishing {} outbox row(s)", rows.size());
            }
            for (Outbox.Row row : rows) {
                // This is the scheduler's thread, so the transaction id comes from the message.
                try (var ignored = MDC.putCloseable(LoggingRecordInterceptor.TRANSACTION_ID,
                        row.message().header().transactionId())) {
                    if (!send(row)) {
                        // The rows already marked sent still commit; the rest are tried next time.
                        return;
                    }
                    outbox.markSent(row.id());
                    log.info("Outbox row {} marked sent paymentId={}", row.id(), row.message().header().paymentId());
                }
            }
        });
    }

    private boolean send(Outbox.Row row) {
        try {
            kafka.send(row.topic(), row.message().header().paymentId().toString(), row.message())
                    .get(10, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | KafkaException e) {
            log.warn("Outbox row {} not sent, will retry: {}", row.id(), e.toString());
            return false;
        }
    }
}
