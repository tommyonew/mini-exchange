package dev.miniexchange.api;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * The numbers are objects, so that a missing field is null and not zero. The ranges are those of section 3.1. An asset
 * has no NUL character, because PostgreSQL cannot even search for it.
 */
public record DepositRequest(@NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,64}") String depositId,
                             @NotNull @Min(1) Long accountId,
                             @NotNull @Pattern(regexp = "[^\\x00]*") String asset,
                             @NotNull @Min(1) @Max(MAX_AMOUNT) Long amount) {

    private static final long MAX_AMOUNT = 1_000_000_000_000_000L;
}
