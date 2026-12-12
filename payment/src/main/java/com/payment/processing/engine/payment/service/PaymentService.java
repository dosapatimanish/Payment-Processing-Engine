package com.payment.processing.engine.payment.service;

import java.util.Optional;
import java.util.UUID;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.dto.PaymentResponse;
import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.repository.PaymentRepository;

@Service
public class PaymentService {

    private final PaymentRepository repository;

    private final PaymentProcessor processor;

    public PaymentService(PaymentRepository repository, PaymentProcessor processor) {
        this.repository = repository;
        this.processor = processor;
    }

    // Not @Transactional: a failed insert must roll back before the existing row is read.
    public PaymentResponse create(CreatePaymentRequest request, String idempotencyKey) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key must be 1 to 255 characters");
        }
        Optional<Payment> existing = repository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), request);
        }
        Payment payment = new Payment(request.payer(), request.payee(), request.amount(), request.currency(),
                idempotencyKey);
        Payment saved;
        try {
            saved = repository.saveAndFlush(payment);
        } catch (DataIntegrityViolationException e) {
            // A concurrent request with the same key may have inserted first.
            return repository.findByIdempotencyKey(idempotencyKey)
                    .map(winner -> replay(winner, request))
                    .orElseThrow(() -> e);
        }
        // Only the request that inserted the row processes it.
        return PaymentResponse.from(processor.process(saved));
    }

    private PaymentResponse replay(Payment payment, CreatePaymentRequest request) {
        boolean sameRequest = payment.getPayer().equals(request.payer())
                && payment.getPayee().equals(request.payee())
                && request.amount() != null && payment.getAmount().compareTo(request.amount()) == 0
                && payment.getCurrency().equals(request.currency());
        if (!sameRequest) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "Idempotency-Key already used with a different request");
        }
        return PaymentResponse.from(payment);
    }

    public PaymentResponse get(UUID id) {
        return repository.findById(id)
                .map(PaymentResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment not found"));
    }

    public Page<PaymentResponse> list(Pageable pageable) {
        return repository.findAll(pageable).map(PaymentResponse::from);
    }
}
