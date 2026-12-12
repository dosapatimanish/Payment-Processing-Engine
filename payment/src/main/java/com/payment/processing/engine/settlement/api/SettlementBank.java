package com.payment.processing.engine.settlement.api;

import java.math.BigDecimal;
import java.util.UUID;

/** Public API of the settlement module. */
public interface SettlementBank {

    /** Returns {@code false} if the bank rejects the transfer. */
    boolean settle(UUID paymentId, String payee, BigDecimal amount, String currency);
}
