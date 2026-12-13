package com.payment.processing.engine.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionOperations;

import com.payment.processing.engine.events.Message;

/** Does the work of a message once, however often Kafka delivers it. */
public class Inbox {

    private static final Logger log = LoggerFactory.getLogger(Inbox.class);

    private final JdbcTemplate jdbc;
    private final TransactionOperations transaction;
    private final String table;

    Inbox(JdbcTemplate jdbc, TransactionOperations transaction, String schema) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.table = schema + ".processed_event";
    }

    /** The event id and everything {@code work} writes commit together, or not at all. */
    public void once(Message message, Runnable work) {
        transaction.executeWithoutResult(status -> {
            int added = jdbc.update("insert into " + table + " (event_id) values (?) on conflict do nothing",
                    message.header().eventId());
            if (added == 0) {
                log.info("Ignored repeat of {} paymentId={} eventId={}", message.getClass().getSimpleName(),
                        message.header().paymentId(), message.header().eventId());
                return;
            }
            log.info("New {} paymentId={} eventId={}", message.getClass().getSimpleName(),
                    message.header().paymentId(), message.header().eventId());
            work.run();
        });
    }
}
