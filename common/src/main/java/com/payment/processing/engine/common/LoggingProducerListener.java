package com.payment.processing.engine.common;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.support.ProducerListener;

import com.payment.processing.engine.events.Message;

/** Logs each message once Kafka has confirmed (or refused) it. */
class LoggingProducerListener implements ProducerListener<Object, Object> {

    private static final Logger log = LoggerFactory.getLogger(LoggingProducerListener.class);

    @Override
    public void onSuccess(ProducerRecord<Object, Object> record, RecordMetadata metadata) {
        // Runs on the producer's own thread, so the transaction id comes from the message.
        try (var ignored = transaction(record)) {
            log.info("SENT {} paymentId={} topic={} partition={} offset={}", type(record), record.key(),
                    record.topic(), metadata.partition(), metadata.offset());
            log.debug("SENT payload {}", record.value());
        }
    }

    @Override
    public void onError(ProducerRecord<Object, Object> record, RecordMetadata metadata, Exception exception) {
        try (var ignored = transaction(record)) {
            log.error("SEND FAILED {} paymentId={} topic={}", type(record), record.key(), record.topic(),
                    exception);
        }
    }

    private static MDC.MDCCloseable transaction(ProducerRecord<Object, Object> record) {
        return record.value() instanceof Message message
                ? MDC.putCloseable(LoggingRecordInterceptor.TRANSACTION_ID, message.header().transactionId())
                : null;
    }

    private static String type(ProducerRecord<Object, Object> record) {
        return record.value().getClass().getSimpleName();
    }
}
