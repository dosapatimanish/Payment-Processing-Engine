package com.payment.processing.engine.settlement;

import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.payment.processing.engine.settlement.service.BankOutcomeUnknownException;
import com.payment.processing.engine.settlement.service.SettlementService;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

// The bank is WireMock. Messaging is off: this tests how the bank is called.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = { "spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false",
        "bank.read-timeout=500ms", "resilience4j.retry.instances.bank.wait-duration=10ms" })
class SettlementResilienceTest {

    static final WireMockServer bank = new WireMockServer(options().dynamicPort());

    static {
        bank.start();
    }

    @DynamicPropertySource
    static void bankUrl(DynamicPropertyRegistry registry) {
        registry.add("bank.url", bank::baseUrl);
    }

    @Autowired
    SettlementService settlement;

    @Autowired
    CircuitBreakerRegistry breakers;

    private final UUID payment = UUID.randomUUID();

    @BeforeEach
    void reset() {
        bank.resetAll();
        breakers.circuitBreaker("bank").reset();
    }

    private boolean settle() {
        return settlement.settle(payment, "bob", BigDecimal.TEN, "INR");
    }

    private void transferReturns(String status, int delayMillis) {
        bank.stubFor(post(urlPathEqualTo("/transfers"))
                .willReturn(okJson("{\"status\":\"" + status + "\"}").withFixedDelay(delayMillis)));
    }

    private void statusReturns(String status) {
        bank.stubFor(get(urlPathMatching("/transfers/.+")).willReturn(okJson("{\"status\":\"" + status + "\"}")));
    }

    @Test
    void reportsWhatTheBankSaid() {
        transferReturns("ACCEPTED", 0);
        assertThat(settle()).isTrue();

        transferReturns("REJECTED", 0);
        assertThat(settle()).isFalse();
    }

    @Test
    void timeoutIsSettledByAskingTheBank() {
        transferReturns("ACCEPTED", 2_000);
        statusReturns("ACCEPTED");

        assertThat(settle()).isTrue();

        // Three attempts, all with the same reference, then one question.
        bank.verify(3, postRequestedFor(urlPathEqualTo("/transfers"))
                .withRequestBody(matchingJsonPath("$.reference", equalTo(payment.toString()))));
        bank.verify(1, getRequestedFor(urlPathEqualTo("/transfers/" + payment)));
    }

    @Test
    void unknownOutcomeIsNotTreatedAsRejected() {
        transferReturns("ACCEPTED", 2_000);
        // No status stub, so the bank answers 404.

        assertThatThrownBy(this::settle).isInstanceOf(BankOutcomeUnknownException.class);
    }

    @Test
    void circuitOpensAndStopsCallingTheBank() {
        bank.stubFor(post(urlPathEqualTo("/transfers"))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.serverError()));
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(this::settle).isInstanceOf(BankOutcomeUnknownException.class);
        }
        assertThat(breakers.circuitBreaker("bank").getState()).isEqualTo(CircuitBreaker.State.OPEN);
        bank.resetRequests();

        assertThatThrownBy(this::settle).isInstanceOf(BankOutcomeUnknownException.class);

        assertThat(bank.getAllServeEvents()).isEmpty();
    }
}
