package com.payment.processing.engine.payment.controller;

import java.net.URI;
import java.util.UUID;

import org.slf4j.MDC;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.data.web.PagedModel;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.payment.processing.engine.payment.dto.CreatePaymentRequest;
import com.payment.processing.engine.payment.dto.PaymentResponse;
import com.payment.processing.engine.payment.service.PaymentService;
import jakarta.validation.Valid;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    private final PaymentService service;

    public PaymentController(PaymentService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> create(@RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody CreatePaymentRequest request) {
        // RequestLoggingFilter has put the transaction id on this thread.
        PaymentResponse payment = service.create(request, idempotencyKey, MDC.get("transactionId"));
        return ResponseEntity.created(URI.create("/payments/" + payment.id()))
                .header("X-Transaction-Id", payment.transactionId())
                .body(payment);
    }

    @GetMapping("/{id}")
    public PaymentResponse get(@PathVariable UUID id) {
        return service.get(id);
    }

    @GetMapping
    public PagedModel<PaymentResponse> list(
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        return new PagedModel<>(service.list(pageable));
    }
}
