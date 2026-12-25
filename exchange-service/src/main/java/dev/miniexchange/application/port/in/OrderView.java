package dev.miniexchange.application.port.in;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.OrderTerms;
import java.time.Instant;

/** A stored order. processedAt is null until the engine has seen it. */
public record OrderView(long orderId, String clientOrderId, OrderTerms terms, long filledQuantity,
                        OrderStatus status, Instant acceptedAt, Instant processedAt) {
}
