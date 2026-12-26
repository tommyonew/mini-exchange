package dev.miniexchange.api;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * The numbers are objects, so that a missing field is null and not zero. The ranges are those of section 3.1. A symbol
 * has no NUL character, because PostgreSQL cannot even search for it.
 */
public record PlaceOrderRequest(@NotNull @Min(1) Long accountId,
                                @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,64}") String clientOrderId,
                                @NotNull @Pattern(regexp = "[^\\x00]*") String symbol,
                                @NotNull OrderSide side,
                                @NotNull @Min(1) @Max(MAX_LIMIT_PRICE) Long limitPrice,
                                @NotNull @Min(1) @Max(MAX_QUANTITY) Long quantity) {

    private static final long MAX_LIMIT_PRICE = 100_000_000;
    private static final long MAX_QUANTITY = 10_000_000;
}
