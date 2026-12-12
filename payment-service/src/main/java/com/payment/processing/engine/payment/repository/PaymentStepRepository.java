package com.payment.processing.engine.payment.repository;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.payment.processing.engine.payment.entity.PaymentStep;

public interface PaymentStepRepository extends JpaRepository<PaymentStep, Long> {

    List<PaymentStep> findByPaymentIdOrderById(UUID paymentId);
}
