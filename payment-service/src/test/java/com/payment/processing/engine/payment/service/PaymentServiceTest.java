package com.payment.processing.engine.payment.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.web.server.ResponseStatusException;

import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.entity.PaymentStatus;
import com.payment.processing.engine.payment.messaging.PaymentCoordinator;
import com.payment.processing.engine.payment.repository.PaymentRepository;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    PaymentRepository repository;

    @Mock
    PaymentCoordinator coordinator;

    @Spy
    TransactionOperations transaction = TransactionOperations.withoutTransaction();

    @InjectMocks
    PaymentService service;

    private final CreatePaymentRequest request = new CreatePaymentRequest("alice", "bob", new BigDecimal("10.50"),
            "INR");

    private Payment stored(String amount) {
        return new Payment("alice", "bob", new BigDecimal(amount), "INR", "key", "TXN-TEST");
    }

    @Test
    void createsInitiatedPayment() {
        when(repository.findByIdempotencyKey("key")).thenReturn(Optional.empty());
        when(repository.saveAndFlush(any(Payment.class))).thenAnswer(call -> call.getArgument(0));

        var response = service.create(request, "key", "trace");

        assertThat(response.status()).isEqualTo(PaymentStatus.INITIATED);
        assertThat(response.amount()).isEqualByComparingTo("10.50");
    }

    @Test
    void replaysExistingPaymentWithoutSaving() {
        // The database returns four decimals; that must still match.
        when(repository.findByIdempotencyKey("key")).thenReturn(Optional.of(stored("10.5000")));

        assertThat(service.create(request, "key", "trace").amount()).isEqualByComparingTo("10.50");
        verify(repository, never()).saveAndFlush(any());
    }

    @Test
    void rejectsReusedKeyWithDifferentRequest() {
        when(repository.findByIdempotencyKey("key")).thenReturn(Optional.of(stored("99")));

        assertStatus(() -> service.create(request, "key", "trace"), HttpStatus.UNPROCESSABLE_CONTENT);
    }

    @Test
    void returnsWinnerWhenConcurrentInsertFails() {
        when(repository.findByIdempotencyKey("key"))
                .thenReturn(Optional.empty(), Optional.of(stored("10.50")));
        when(repository.saveAndFlush(any(Payment.class))).thenThrow(new DataIntegrityViolationException("duplicate"));

        assertThat(service.create(request, "key", "trace").payer()).isEqualTo("alice");
    }

    @Test
    void rethrowsIntegrityErrorThatIsNotADuplicateKey() {
        var failure = new DataIntegrityViolationException("other constraint");
        when(repository.findByIdempotencyKey("key")).thenReturn(Optional.empty());
        when(repository.saveAndFlush(any(Payment.class))).thenThrow(failure);

        assertThatThrownBy(() -> service.create(request, "key", "trace")).isSameAs(failure);
    }

    @Test
    void rejectsBlankOrTooLongKey() {
        assertStatus(() -> service.create(request, " ", "trace"), HttpStatus.BAD_REQUEST);
        assertStatus(() -> service.create(request, "k".repeat(256), "trace"), HttpStatus.BAD_REQUEST);
        verifyNoInteractions(repository);
    }

    @Test
    void reportsMissingPayment() {
        UUID id = UUID.randomUUID();
        when(repository.findById(id)).thenReturn(Optional.empty());

        assertStatus(() -> service.get(id), HttpStatus.NOT_FOUND);
    }

    private void assertStatus(Runnable call, HttpStatus status) {
        assertThatThrownBy(call::run).isInstanceOfSatisfying(ResponseStatusException.class,
                e -> assertThat(e.getStatusCode()).isEqualTo(status));
    }
}
