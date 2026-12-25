package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.OrderTerms;

/** A request to the engine. The event id makes sure that it takes effect only once. */
public sealed interface OrderCommand {

    String eventId();

    long orderId();

    record Place(String eventId, long orderId, OrderTerms terms) implements OrderCommand {
    }

    record Cancel(String eventId, long orderId) implements OrderCommand {
    }
}
