package dev.miniexchange.api;

import java.time.Instant;

/** The reply of every order endpoint. processedAt is null until the engine has seen the order. */
public record OrderResponse(long orderId, long accountId, String clientOrderId, String symbol, OrderSide side,
                            long limitPrice, long quantity, long filledQuantity, String status,
                            Instant acceptedAt, Instant processedAt) {
}
