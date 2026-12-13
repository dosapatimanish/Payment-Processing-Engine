package com.payment.processing.engine.payment.service;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.web.server.ResponseStatusException;

import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.dto.PaymentResponse;
import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.entity.PaymentStatus;
import com.payment.processing.engine.payment.entity.PaymentStep;
import com.payment.processing.engine.payment.entity.Resolution;
import com.payment.processing.engine.payment.entity.SagaStep;
import com.payment.processing.engine.payment.messaging.PaymentCoordinator;
import com.payment.processing.engine.payment.repository.PaymentRepository;
import com.payment.processing.engine.payment.repository.PaymentStepRepository;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentCoordinator coordinator;
    private final PaymentStepRepository steps;

    private final TransactionOperations transaction;

    public PaymentService(PaymentRepository repository, PaymentCoordinator coordinator,
            PaymentStepRepository steps, TransactionOperations transaction) {
        this.transaction = transaction;
        this.repository = repository;
        this.coordinator = coordinator;
        this.steps = steps;
    }

    // Not @Transactional: a failed insert must roll back before the existing row is read.
    public PaymentResponse create(CreatePaymentRequest request, String idempotencyKey, String transactionId) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 255) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key must be 1 to 255 characters");
        }
        Optional<Payment> existing = repository.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            log.info("Idempotency key already used, returning paymentId={}", existing.get().getId());
            return replay(existing.get(), request);
        }
        Payment payment = new Payment(request.payer(), request.payee(), request.amount(), request.currency(),
                idempotencyKey, transactionId);
        Payment saved;
        try {
            // The payment and its first command are saved together, and only the request
            // that inserted the row processes it.
            saved = transaction.execute(status -> {
                Payment inserted = repository.saveAndFlush(payment);
                coordinator.start(inserted);
                return inserted;
            });
        } catch (DataIntegrityViolationException e) {
            // A concurrent request with the same key may have inserted first.
            log.warn("Insert rejected by the database, looking for a concurrent request: {}",
                    e.getMostSpecificCause().getMessage());
            return repository.findByIdempotencyKey(idempotencyKey)
                    .map(winner -> replay(winner, request))
                    .orElseThrow(() -> e);
        }
        log.info("Payment created paymentId={} payer={} payee={} amount={} {}", saved.getId(), saved.getPayer(),
                saved.getPayee(), saved.getAmount(), saved.getCurrency());
        return PaymentResponse.from(saved);
    }

    private PaymentResponse replay(Payment payment, CreatePaymentRequest request) {
        follow(payment);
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
        log.debug("Fetching paymentId={}", id);
        return repository.findById(id)
                .map(payment -> {
                    follow(payment);
                    return PaymentResponse.from(payment);
                })
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment not found"));
    }

    public List<PaymentResponse> underReview() {
        return repository.findByStatusOrderByCreatedAt(PaymentStatus.NEEDS_REVIEW).stream()
                .map(PaymentResponse::from)
                .toList();
    }

    /** The step a payment under review is stuck at. Empty for any other payment. */
    public Optional<SagaStep> stuckAt(UUID id) {
        return repository.findById(id)
                .filter(payment -> payment.getStatus() == PaymentStatus.NEEDS_REVIEW)
                .map(Payment::getSagaStep);
    }

    public void resolve(UUID id, Resolution resolution) {
        transaction.executeWithoutResult(status -> {
            Payment payment = repository.findById(id)
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment not found"));
            // A late reply or another reviewer may have got there first.
            if (payment.getStatus() != PaymentStatus.NEEDS_REVIEW) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "This payment is no longer under review");
            }
            follow(payment);
            coordinator.resolve(payment, resolution);
        });
    }

    public List<PaymentStep> steps(UUID paymentId) {
        return steps.findByPaymentIdOrderById(paymentId);
    }

    // Later log lines of this request belong to the payment's own transaction.
    private static void follow(Payment payment) {
        if (payment.getTransactionId() != null) {
            MDC.put("transactionId", payment.getTransactionId());
        }
    }

    public Page<PaymentResponse> list(Pageable pageable) {
        log.debug("Listing payments {}", pageable);
        return repository.findAll(pageable).map(PaymentResponse::from);
    }
}
