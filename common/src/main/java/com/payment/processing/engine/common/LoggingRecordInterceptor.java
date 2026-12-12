package com.payment.processing.engine.common;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;

import com.payment.processing.engine.events.Message;

/**
 * Logs each received message and keeps its transaction id on the listener thread until the
 * record is finished with, so error logs carry it too.
 */
class LoggingRecordInterceptor implements RecordInterceptor<Object, Object> {

    static final String TRANSACTION_ID = "transactionId";

    private static final Logger log = LoggerFactory.getLogger(LoggingRecordInterceptor.class);

    private final ThreadLocal<Long> startedAt = new ThreadLocal<>();

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
            Consumer<Object, Object> consumer) {
        startedAt.set(System.nanoTime());
        if (record.value() instanceof Message message) {
            MDC.put(TRANSACTION_ID, message.header().transactionId());
        }
        log.info("RECEIVED {} paymentId={} topic={} partition={} offset={}", type(record), record.key(),
                record.topic(), record.partition(), record.offset());
        log.debug("RECEIVED payload {}", record.value());
        return record;
    }

    @Override
    public void success(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        log.info("HANDLED {} paymentId={} in {} ms", type(record), record.key(), elapsedMillis());
    }

    @Override
    public void failure(ConsumerRecord<Object, Object> record, Exception exception,
            Consumer<Object, Object> consumer) {
        log.error("FAILED {} paymentId={} after {} ms", type(record), record.key(), elapsedMillis(), exception);
    }

    @Override
    public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        MDC.remove(TRANSACTION_ID);
        startedAt.remove();
    }

    private long elapsedMillis() {
        Long start = startedAt.get();
        return start == null ? 0 : (System.nanoTime() - start) / 1_000_000;
    }

    private static String type(ConsumerRecord<Object, Object> record) {
        return record.value() == null ? "unreadable message" : record.value().getClass().getSimpleName();
    }
}
