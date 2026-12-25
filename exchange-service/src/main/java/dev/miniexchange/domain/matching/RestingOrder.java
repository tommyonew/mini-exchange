package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderTerms;

/** An order in the book. Only its filled quantity changes, so a fill never moves it to another place. */
final class RestingOrder {

    private final long orderId;
    private final OrderTerms terms;
    private final long seq;
    private long filledQuantity;

    RestingOrder(long orderId, OrderTerms terms, long filledQuantity, long seq) {
        this.orderId = orderId;
        this.terms = terms;
        this.seq = seq;
        this.filledQuantity = filledQuantity;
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
        return terms.quantity() - filledQuantity;
    }

    long seq() {
        return seq;
    }

    /** Only the book calls this, because a full order must also leave the book. */
    void fill(long quantity) {
        filledQuantity = Math.addExact(filledQuantity, quantity);
    }
}
