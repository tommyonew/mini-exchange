package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderTerms;

/** An order that waits in the book. */
public record LiveOrder(long orderId, OrderTerms terms, long filledQuantity, long seq) {
}
