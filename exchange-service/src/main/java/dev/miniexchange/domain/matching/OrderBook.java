package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.Side;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.TreeSet;

/** The open orders of one symbol. It keeps them in the order of rule M2 of section 3.2 and makes no trades. */
final class OrderBook {

    private static final Comparator<RestingOrder> LOWEST_PRICE =
            Comparator.comparingLong(order -> order.terms().limitPrice());

    private final NavigableSet<RestingOrder> buys =
            new TreeSet<>(LOWEST_PRICE.reversed().thenComparingLong(RestingOrder::seq));
    private final NavigableSet<RestingOrder> sells =
            new TreeSet<>(LOWEST_PRICE.thenComparingLong(RestingOrder::seq));
    private final Map<Long, RestingOrder> ordersById = new HashMap<>();

    /** The order that trades first: the best price, and at one price the lowest sequence number. */
    Optional<RestingOrder> best(Side side) {
        NavigableSet<RestingOrder> orders = ordersOf(side);
        return orders.isEmpty() ? Optional.empty() : Optional.of(orders.first());
    }

    /** Refuses an order whose id or place is taken. Otherwise one of the two would vanish without an error. */
    void rest(RestingOrder order) {
        if (ordersById.putIfAbsent(order.orderId(), order) != null || !ordersOf(order.terms().side()).add(order)) {
            throw new IllegalStateException("order " + order.orderId() + " with sequence number " + order.seq()
                    + " meets an order with the same id or the same place");
        }
    }

    /** Fills a part of the order or all of it. A full order leaves the book, any other keeps its place. */
    void fill(RestingOrder order, long quantity) {
        order.fill(quantity);
        if (order.openQuantity() == 0) {
            remove(order.orderId());
        }
    }

    /** Takes the order out of the book. Finds nothing when the order is not in this book. */
    Optional<RestingOrder> remove(long orderId) {
        Optional<RestingOrder> removed = Optional.ofNullable(ordersById.remove(orderId));
        removed.ifPresent(order -> ordersOf(order.terms().side()).remove(order));
        return removed;
    }

    private NavigableSet<RestingOrder> ordersOf(Side side) {
        return side == Side.BUY ? buys : sells;
    }
}
