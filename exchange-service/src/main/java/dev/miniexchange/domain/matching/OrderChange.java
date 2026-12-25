package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderStatus;

/** seq is the number that the order got when it was placed. A later change repeats it, see section 4.8. */
public record OrderChange(long orderId, OrderStatus status, long filledQuantity, long seq) {
}
