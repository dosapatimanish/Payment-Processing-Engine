package com.payment.processing.engine.account.dto;

import java.math.BigDecimal;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

public record CreateAccountRequest(
        // No colon, so a user account can never collide with the "system:" ledger accounts.
        @NotNull @Pattern(regexp = "[A-Za-z0-9._-]{1,64}", message = "use 1 to 64 letters, digits, . _ -") String id,
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be 3 uppercase letters") String currency,
        @NotNull @PositiveOrZero @Digits(integer = 15, fraction = 4) BigDecimal balance,
        @NotNull @Positive @Digits(integer = 15, fraction = 4) BigDecimal perTransactionLimit) {
}
