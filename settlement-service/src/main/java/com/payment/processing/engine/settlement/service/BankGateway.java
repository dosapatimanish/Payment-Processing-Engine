package com.payment.processing.engine.settlement.service;

import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.RetryRegistry;
import io.github.resilience4j.retry.annotation.Retry;

/**
 * HTTP calls to the external bank. The payment id is the bank reference: it is the same on
 * every attempt, so the bank can tell a repeat from a second transfer.
 */
@Service
public class BankGateway {

    public enum Outcome {
        ACCEPTED,
        REJECTED
    }

    record Transfer(String reference, String payee, BigDecimal amount, String currency) {
    }

    record Answer(String status) {
    }

    private static final Logger log = LoggerFactory.getLogger(BankGateway.class);

    private final RestClient bank;

    BankGateway(@Value("${bank.url}") String url, @Value("${bank.connect-timeout}") Duration connectTimeout,
            @Value("${bank.read-timeout}") Duration readTimeout, RetryRegistry retries,
            CircuitBreakerRegistry breakers) {
        var requests = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(connectTimeout).build());
        requests.setReadTimeout(readTimeout);
        this.bank = RestClient.builder().baseUrl(url).requestFactory(requests).build();

        retries.retry("bank").getEventPublisher().onRetry(event -> log.warn("Bank call failed, retry {} in {} ms: {}",
                event.getNumberOfRetryAttempts(), event.getWaitInterval().toMillis(),
                String.valueOf(event.getLastThrowable())));
        breakers.circuitBreaker("bank").getEventPublisher()
                .onStateTransition(event -> log.warn("Bank circuit breaker {}", event.getStateTransition()));
    }

    /** Empty if the bank answered without saying accepted or rejected. */
    @Retry(name = "bank")
    @CircuitBreaker(name = "bank")
    public Optional<Outcome> transfer(UUID paymentId, String payee, BigDecimal amount, String currency) {
        return outcome(bank.post().uri("/transfers")
                .body(new Transfer(paymentId.toString(), payee, amount, currency))
                .retrieve().body(Answer.class));
    }

    /** What the bank did with an earlier transfer. Empty if it cannot say. */
    @CircuitBreaker(name = "bank")
    public Optional<Outcome> status(UUID paymentId) {
        try {
            return outcome(bank.get().uri("/transfers/{reference}", paymentId).retrieve().body(Answer.class));
        } catch (HttpClientErrorException.NotFound e) {
            return Optional.empty();
        }
    }

    private static Optional<Outcome> outcome(Answer answer) {
        if (answer == null || answer.status() == null) {
            return Optional.empty();
        }
        return switch (answer.status()) {
            case "ACCEPTED" -> Optional.of(Outcome.ACCEPTED);
            case "REJECTED" -> Optional.of(Outcome.REJECTED);
            default -> Optional.empty();
        };
    }
}
