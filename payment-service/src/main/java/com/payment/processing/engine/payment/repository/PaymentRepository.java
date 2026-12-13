package com.payment.processing.engine.payment.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import com.payment.processing.engine.payment.entity.Payment;
import com.payment.processing.engine.payment.entity.PaymentStatus;

public interface PaymentRepository extends JpaRepository<Payment, UUID> {

    Optional<Payment> findByIdempotencyKey(String idempotencyKey);

    List<Payment> findByStatusOrderByCreatedAt(PaymentStatus status);

    /** Rows stay locked until the transaction ends; other instances skip them. */
    @Query(value = "select * from {h-schema}payment where status = 'INITIATED' and deadline < :now "
            + "order by deadline limit 50 for update skip locked", nativeQuery = true)
    List<Payment> lockOverdue(Instant now);
}
