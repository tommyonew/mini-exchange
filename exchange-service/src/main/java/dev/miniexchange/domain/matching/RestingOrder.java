package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderTerms;

/** An order in the book of the engine. */
final class RestingOrder {

    private final long orderId;
    private final OrderTerms terms;
    private final long filledQuantity;
    private final long seq;

    RestingOrder(long orderId, OrderTerms terms, long filledQuantity, long seq) {
        this.orderId = orderId;
        this.terms = terms;
        this.filledQuantity = filledQuantity;
        this.seq = seq;
    }

    long orderId() {
        return orderId;
    }

    OrderTerms terms() {
        return terms;
    }

    long filledQuantity() {
        return filledQuantity;
    }

    long openQuantity() {
        return 0;
    }

    long seq() {
        return seq;
    }
}
