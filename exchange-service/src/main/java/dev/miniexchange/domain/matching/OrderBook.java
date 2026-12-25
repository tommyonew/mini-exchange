package dev.miniexchange.domain.matching;

import dev.miniexchange.domain.order.Side;
import java.util.Optional;

/** The open orders of one symbol. It keeps them in the order of rule M2 of section 3.2 and makes no trades. */
final class OrderBook {

    /** The order that trades first: the best price, and at one price the lowest sequence number. */
    Optional<RestingOrder> best(Side side) {
        return Optional.empty();
    }

    void rest(RestingOrder order) {
    }
}
