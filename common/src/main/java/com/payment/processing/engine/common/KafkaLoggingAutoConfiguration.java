package com.payment.processing.engine.common;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.ProducerListener;

/** Gives every service the same Kafka and method logs. */
@AutoConfiguration
public class KafkaLoggingAutoConfiguration {

    @Bean
    MethodLoggingAspect methodLoggingAspect() {
        return new MethodLoggingAspect();
    }

    @Bean
    RecordInterceptor<Object, Object> loggingRecordInterceptor() {
        return new LoggingRecordInterceptor();
    }

    @Bean
    ProducerListener<Object, Object> loggingProducerListener() {
        return new LoggingProducerListener();
    }
}
