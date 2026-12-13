package com.payment.processing.engine.common;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.payment.processing.engine.events.Message;

import tools.jackson.databind.json.JsonMapper;

/** Messages waiting to be sent, saved in the same database transaction as the change they announce. */
public class Outbox {

    private static final Logger log = LoggerFactory.getLogger(Outbox.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    record Row(long id, String topic, Message message) {
    }

    private final JdbcTemplate jdbc;
    private final String table;

    Outbox(JdbcTemplate jdbc, String schema) {
        this.jdbc = jdbc;
        this.table = schema + ".outbox";
    }

    /** Fails outside a transaction: the message must commit or roll back with the business change. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, Message message) {
        jdbc.update("insert into " + table + " (event_id, topic, message_type, payload) values (?, ?, ?, ?)",
                message.header().eventId(), topic, message.getClass().getSimpleName(),
                JSON.writeValueAsString(message));
        log.info("Saved to outbox {} paymentId={} topic={} eventId={}", message.getClass().getSimpleName(),
                message.header().paymentId(), topic, message.header().eventId());
    }

    /** Rows stay locked until the transaction ends; other instances skip them. */
    List<Row> lockUnsent(int limit) {
        return jdbc.query("select id, topic, message_type, payload from " + table
                + " where sent_at is null order by id limit ? for update skip locked",
                (row, number) -> new Row(row.getLong("id"), row.getString("topic"),
                        read(row.getString("message_type"), row.getString("payload"))),
                limit);
    }

    void markSent(long id) {
        jdbc.update("update " + table + " set sent_at = now() where id = ?", id);
    }

    private static Message read(String type, String payload) {
        try {
            Class<?> target = Class.forName(Message.class.getPackageName() + "." + type);
            return (Message) JSON.readValue(payload, target);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Unknown message type in the outbox: " + type, e);
        }
    }
}
