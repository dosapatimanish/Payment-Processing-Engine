package com.payment.processing.engine.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;

import com.payment.processing.engine.events.Header;
import com.payment.processing.engine.events.PaymentSettled;
import com.payment.processing.engine.events.Topics;
import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.entity.PaymentStatus;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.payment.repository.PaymentStepRepository;
import com.payment.processing.engine.payment.service.PaymentService;

// Replies that never come, with deadlines short enough to test.
@Import({ TestcontainersConfiguration.class, FakeServices.class })
@AutoConfigureMockMvc
@SpringBootTest(properties = { "saga.step-timeout=2s", "saga.check-interval=200ms", "saga.max-resends=1" })
class SagaRecoveryTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    PaymentService payments;

    @Autowired
    PaymentRepository repository;

    @Autowired
    PaymentStepRepository steps;

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    private UUID pay(String payee, String amount) {
        return payments.create(new CreatePaymentRequest("alice", payee, new BigDecimal(amount), "INR"),
                UUID.randomUUID().toString(), "TXN-" + UUID.randomUUID()).id();
    }

    @Test
    void failsWhenNoFeeComes() throws Exception {
        UUID id = pay("bob", "13");

        awaitStatus(id, PaymentStatus.FAILED);
        assertThat(reason(id)).isEqualTo("Timed out calculating the fee");
    }

    @Test
    void releasesTheHoldWhenItIsNeverConfirmed() throws Exception {
        UUID id = pay("silent-hold", "10");

        awaitStatus(id, PaymentStatus.FAILED);
        assertThat(reason(id)).isEqualTo("Timed out holding funds");
        assertThat(history(id)).contains("TIMED_OUT", "HOLD_RELEASED");
    }

    @Test
    void sendsTheSettlementAgain() throws Exception {
        UUID id = pay("slow-bank", "10");

        awaitStatus(id, PaymentStatus.COMPLETED);
        assertThat(history(id)).contains("RETRIED");
    }

    @Test
    void flagsForReviewAndKeepsTheHoldUntilTheBankAnswers() throws Exception {
        UUID id = pay("silent-bank", "10");

        awaitStatus(id, PaymentStatus.NEEDS_REVIEW);
        assertThat(history(id)).contains("RETRIED", "NEEDS_REVIEW").doesNotContain("HOLD_RELEASED");

        // The answer turns up late and still finishes the payment.
        kafka.send(Topics.PAYMENT_REPLIES, id.toString(),
                new PaymentSettled(Header.first(id, "TXN-LATE"))).join();
        awaitStatus(id, PaymentStatus.COMPLETED);
    }

    @Test
    void reviewerSaysWhatTheBankDid() throws Exception {
        UUID paid = pay("silent-bank", "10");
        UUID unpaid = pay("silent-bank", "11");
        awaitStatus(paid, PaymentStatus.NEEDS_REVIEW);
        awaitStatus(unpaid, PaymentStatus.NEEDS_REVIEW);

        mvc.perform(get("/ui/review")).andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString(paid.toString())));
        mvc.perform(get("/ui/payments/" + paid))
                .andExpect(content().string(org.hamcrest.Matchers.containsString("BANK_DID_NOT_PAY")));

        // Nothing happens until the reviewer ticks the box.
        mvc.perform(post("/ui/payments/{id}/resolve", paid).param("resolution", "BANK_PAID"))
                .andExpect(status().isOk());
        assertThat(repository.findById(paid).orElseThrow().getStatus()).isEqualTo(PaymentStatus.NEEDS_REVIEW);

        resolve(paid, "BANK_PAID");
        resolve(unpaid, "BANK_DID_NOT_PAY");

        awaitStatus(paid, PaymentStatus.COMPLETED);
        awaitStatus(unpaid, PaymentStatus.FAILED);
        assertThat(reason(paid)).isNull();
        assertThat(reason(unpaid)).isEqualTo("Not paid by the bank, confirmed by reviewer");
    }

    @Test
    void reviewerCanTryAgain() throws Exception {
        UUID id = pay("silent-bank", "10");
        awaitStatus(id, PaymentStatus.NEEDS_REVIEW);

        mvc.perform(post("/ui/payments/{id}/resolve", id).param("resolution", "TRY_AGAIN"))
                .andExpect(status().is3xxRedirection());

        assertThat(history(id)).contains("REVIEWED");
        // Still no answer, so it comes back.
        awaitStatus(id, PaymentStatus.NEEDS_REVIEW);
    }

    private void resolve(UUID id, String resolution) throws Exception {
        mvc.perform(post("/ui/payments/{id}/resolve", id).param("resolution", resolution).param("checked", "true"))
                .andExpect(status().is3xxRedirection());
    }

    private String reason(UUID id) {
        return repository.findById(id).orElseThrow().getFailureReason();
    }

    private java.util.List<String> history(UUID id) {
        return steps.findByPaymentIdOrderById(id).stream().map(step -> step.getStep()).toList();
    }

    private void awaitStatus(UUID id, PaymentStatus status) throws InterruptedException {
        Supplier<PaymentStatus> current = () -> repository.findById(id).orElseThrow().getStatus();
        for (int attempt = 0; attempt < 300 && current.get() != status; attempt++) {
            Thread.sleep(100);
        }
        assertThat(current.get()).isEqualTo(status);
    }
}
