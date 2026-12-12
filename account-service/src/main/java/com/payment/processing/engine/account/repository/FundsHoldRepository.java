package com.payment.processing.engine.account.repository;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

import com.payment.processing.engine.account.entity.FundsHold;

import jakarta.persistence.LockModeType;

public interface FundsHoldRepository extends JpaRepository<FundsHold, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select h from FundsHold h where h.paymentId = :paymentId")
    Optional<FundsHold> lockByPaymentId(UUID paymentId);
}
