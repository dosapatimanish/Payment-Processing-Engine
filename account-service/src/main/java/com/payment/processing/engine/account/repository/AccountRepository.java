package com.payment.processing.engine.account.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import com.payment.processing.engine.account.entity.Account;

import jakarta.persistence.LockModeType;

public interface AccountRepository extends JpaRepository<Account, String> {

    /** Row lock held until the transaction ends. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from Account a where a.id = :id")
    Optional<Account> lockById(String id);

    /** Opens one of the bank's own accounts the first time a currency needs it. */
    @Modifying
    @Query(value = "insert into {h-schema}account (id, currency, balance, held_amount, per_transaction_limit, status) "
            + "values (:id, :currency, 0, 0, 0, 'ACTIVE') on conflict (id) do nothing", nativeQuery = true)
    void openIfMissing(String id, String currency);
}
