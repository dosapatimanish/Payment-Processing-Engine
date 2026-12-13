package com.payment.processing.engine.payment.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import com.payment.processing.engine.payment.TestcontainersConfiguration;
import com.payment.processing.engine.payment.FakeServices;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.payment.repository.PaymentStepRepository;

@Import({ TestcontainersConfiguration.class, FakeServices.class })
@SpringBootTest(properties = "spring.jpa.hibernate.ddl-auto=validate")
@AutoConfigureMockMvc
class PaymentApiIntegrationTest {

    private static final String VALID = """
            {"payer":"alice","payee":"bob","amount":10.50,"currency":"INR"}""";

    @Autowired
    MockMvc mvc;

    @Autowired
    PaymentRepository repository;

    @Autowired
    PaymentStepRepository steps;

    @BeforeEach
    void clean() {
        // Earlier payments may still be moving; a bulk delete does not check their version.
        repository.deleteAllInBatch();
    }

    private ResultActions create(String key, String body) throws Exception {
        return mvc.perform(post("/payments").header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    @Test
    void paymentCanBeMadeFromTheBrowserPages() throws Exception {
        mvc.perform(get("/")).andExpect(status().isOk());

        String location = mvc.perform(post("/ui/payments").param("idempotencyKey", "ui-1").param("payer", "alice")
                .param("payee", "bob").param("amount", "10.50").param("currency", "INR"))
                .andExpect(status().is3xxRedirection())
                .andReturn().getResponse().getRedirectedUrl();

        mvc.perform(get(location)).andExpect(status().isOk());
        mvc.perform(get("/")).andExpect(status().isOk());
    }

    @Test
    void browserFormShowsInvalidFields() throws Exception {
        mvc.perform(post("/ui/payments").param("idempotencyKey", "ui-2").param("payer", ""))
                .andExpect(status().isOk());
        assertThat(repository.count()).isZero();
    }

    @Test
    void completesThroughKafka() throws Exception {
        ResultActions created = create("ok", VALID)
                .andExpect(jsonPath("$.transactionId").value(org.hamcrest.Matchers.startsWith("TXN-")));
        expectOutcome(created, "COMPLETED");

        var payment = repository.findByIdempotencyKey("ok").orElseThrow();
        Thread.sleep(200);
        assertThat(steps.findByPaymentIdOrderById(payment.getId())).extracting(step -> step.getStep())
                .containsExactly("INITIATED", "FEE_CALCULATED", "FUNDS_HELD", "BANK_ACCEPTED", "LEDGER_POSTED",
                        "COMPLETED");
    }

    @Test
    void failsWhenBankRejects() throws Exception {
        expectOutcome(create("no", VALID.replace("bob", "rejected")), "FAILED");
    }

    private void expectOutcome(ResultActions created, String status) throws Exception {
        String location = created.andReturn().getResponse().getHeader("Location");
        for (int attempt = 0; attempt < 300; attempt++) {
            String body = mvc.perform(get(location)).andReturn().getResponse().getContentAsString();
            if (body.contains("\"status\":\"" + status)) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Payment never reached " + status);
    }

    @Test
    void createsThenReturnsPayment() throws Exception {
        String location = create("key-1", VALID)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("INITIATED"))
                .andExpect(jsonPath("$.createdAt").isNotEmpty())
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payer").value("alice"))
                .andExpect(jsonPath("$.amount").value(10.5));
    }

    @Test
    void listsNewestFirst() throws Exception {
        create("key-1", VALID);
        create("key-2", VALID.replace("alice", "carol"));

        mvc.perform(get("/payments?size=1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].payer").value("carol"))
                .andExpect(jsonPath("$.page.totalElements").value(2));
    }

    @Test
    void simultaneousRequestsCreateOnePayment() throws Exception {
        int threads = 8;
        var start = new CountDownLatch(1);
        var locations = new HashSet<String>();

        try (var pool = Executors.newFixedThreadPool(threads)) {
            var futures = new ArrayList<Future<String>>();
            for (int i = 0; i < threads; i++) {
                Callable<String> task = () -> {
                    start.await();
                    return create("same-key", VALID).andExpect(status().isCreated())
                            .andReturn().getResponse().getHeader("Location");
                };
                futures.add(pool.submit(task));
            }
            start.countDown();
            for (var future : futures) {
                locations.add(future.get());
            }
        }

        assertThat(locations).hasSize(1);
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void rejectsReusedKeyWithDifferentBody() throws Exception {
        create("key-1", VALID);

        create("key-1", VALID.replace("10.50", "99")).andExpect(status().is(422));
    }

    @Test
    void listsInvalidFields() throws Exception {
        create("key-1", """
                {"payer":"","amount":-1,"currency":"in"}""")
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errors.payer").exists())
                .andExpect(jsonPath("$.errors.payee").exists())
                .andExpect(jsonPath("$.errors.amount").exists())
                .andExpect(jsonPath("$.errors.currency").exists());
        assertThat(repository.count()).isZero();
    }

    @Test
    void reportsErrorsAsProblemJson() throws Exception {
        expectProblem(mvc.perform(post("/payments").contentType(MediaType.APPLICATION_JSON).content(VALID)), 400);
        expectProblem(create("key-1", "{bad"), 400);
        expectProblem(mvc.perform(get("/payments/not-a-uuid")), 400);
        expectProblem(mvc.perform(get("/payments/00000000-0000-0000-0000-000000000000")), 404);
        expectProblem(mvc.perform(get("/payments?sort=nope")), 400);
    }

    private void expectProblem(ResultActions result, int code) throws Exception {
        result.andExpect(status().is(code))
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
    }
}
